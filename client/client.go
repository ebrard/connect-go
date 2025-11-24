package client

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/apiversions"
	"github.com/segmentio/kafka-go/protocol/findcoordinator"
	"github.com/segmentio/kafka-go/protocol/heartbeat"
	"github.com/segmentio/kafka-go/protocol/joingroup"
	"github.com/segmentio/kafka-go/protocol/leavegroup"
	"github.com/segmentio/kafka-go/protocol/syncgroup"
)

var tasks = []string{"task1", "task2", "task3", "task4"}

type Client struct {
	groupID       string
	clientID      string
	memberID      string
	generationID  int32
	leaderID      string
	isLeader      bool
	chErr         chan error
	heartbeating  atomic.Bool
	members       []string
	conn          net.Conn
	done          chan struct{}
	stopHeartbeat chan struct{}
	isClosed      atomic.Bool
	tasks         []string
}

func NewClient(clientID string, groupID string) *Client {
	return &Client{
		clientID:      clientID,
		groupID:       groupID,
		members:       make([]string, 0),
		done:          make(chan struct{}),
		stopHeartbeat: make(chan struct{}),
		tasks:         make([]string, 0),
	}
}

func (c *Client) Start() error {

	if err := c.Connect(); err != nil {
		slog.Error("cannot connect", "err", err)
		return err
	}

	defer c.conn.Close()

	if err := c.Join(); err != nil {
		slog.Error("cannot join group", "err", err)
		return err
	}

	defer c.Leave()

	var err error

	for !c.isClosed.Load() {
		select {
		case <-c.done:
			slog.Info("terminated start")
			c.isClosed.Store(true)
		case err = <-c.chErr:
			slog.Error("terminating on error", "err", err)
			c.isClosed.Store(true)
		}
	}

	return err
}

func (c *Client) Connect() (err error) {

	if c.conn, err = net.Dial("tcp", "localhost:9092"); err != nil {
		return err
	}

	var request protocol.Message // current request

	request = &apiversions.Request{}

	if err = protocol.WriteRequest(c.conn, 2, 0, c.clientID, request); err != nil {
		return err
	}

	if _, msg, err := protocol.ReadResponse(c.conn, protocol.ApiVersions, 2); err != nil {
		return err
	} else {
		response := msg.(*apiversions.Response)
		if response.ErrorCode != 0 {
			err = kafka.Error(response.ErrorCode)
			return err
		}
		slog.Debug("ApiVersions", "api_min", response.ApiKey().MinVersion(), "api_max", response.ApiKey().MaxVersion())
	}

	return nil
}

func (c *Client) Join() (err error) {

	slog.Info("joining group", "ID", c.clientID, "member_id", c.memberID, "generation", c.generationID)

	var request protocol.Message // current request

	request = &findcoordinator.Request{
		Key:     c.groupID,
		KeyType: 0, // Group (0)
	}

	if err = protocol.WriteRequest(c.conn, 2, 0, c.clientID, request); err != nil {
		return err
	}

	if _, msg, err := protocol.ReadResponse(c.conn, protocol.FindCoordinator, 2); err != nil {
		return err
	} else {
		response := msg.(*findcoordinator.Response)
		if response.ErrorCode != 0 {
			err = kafka.Error(response.ErrorCode)
			return err
		}
	}

	//todo: here we may need to re-connect to the identified coordinator

	request = &joingroup.Request{
		GroupID:            c.groupID,
		SessionTimeoutMS:   10000, // https://docs.confluent.io/platform/current/installation/configuration/connect/index.html#session-timeout-ms
		RebalanceTimeoutMS: 5000,  // https://docs.confluent.io/platform/current/installation/configuration/connect/index.html#rebalance-timeout-ms
		ProtocolType:       "connect",
		Protocols:          []joingroup.RequestProtocol{{Name: "eager", Metadata: []byte("localhost:8080")}}, // here set IP or hostname, this is also what connect does. eager is a stop-the-world implementation
	}

	if err = protocol.WriteRequest(c.conn, 2, 0, c.clientID, request); err != nil {
		return err
	}

	if _, msg, err := protocol.ReadResponse(c.conn, protocol.JoinGroup, 2); err != nil {
		return err
	} else {
		response := msg.(*joingroup.Response)
		if response.ErrorCode != 0 {
			err = kafka.Error(response.ErrorCode)
			return err
		}
		c.generationID = response.GenerationID
		c.memberID = response.MemberID
		c.leaderID = response.LeaderID

		if c.leaderID == c.memberID {
			slog.Info("currenyly leader", "ID", c.memberID)
			c.isLeader = true
		}

		c.members = c.members[:0]            // reset members list
		for _, m := range response.Members { // fed only for the leader
			c.members = append(c.members, m.MemberID)
		}
	}

	var assignment []syncgroup.RequestAssignment

	if c.isLeader {

		slog.Info("current members", "count", len(c.members))

		assignment = make([]syncgroup.RequestAssignment, 0)

		for i, m := range c.members {

			t := SplitTask(tasks, i, len(c.members))

			a := syncgroup.RequestAssignment{
				MemberID:   m,
				Assignment: []byte(strings.Join(t, ",")),
			}

			slog.Debug("computed assignment", "worker", m, "id", i, "tasks", strings.Join(t, ","))

			assignment = append(assignment, a)

		}

	}

	request = &syncgroup.Request{
		GroupID:      c.groupID,
		GenerationID: c.generationID,
		MemberID:     c.memberID,
		ProtocolType: "connect",
		ProtocolName: "eager",
		Assignments:  assignment,
	}

	if err = protocol.WriteRequest(c.conn, 2, 0, c.clientID, request); err != nil {
		return err
	}

	if _, msg, err := protocol.ReadResponse(c.conn, protocol.SyncGroup, 2); err != nil {
		return err
	} else {
		response := msg.(*syncgroup.Response)
		if response.ErrorCode != 0 {
			err = kafka.Error(response.ErrorCode)
			return err
		}
		c.tasks = strings.Split(string(response.Assignments), ",")
		slog.Info("assignment received", "tasks", c.tasks)
	}

	// heartbeat goroutine, if not already running
	if !c.heartbeating.Load() {
		go c.Heartbeat()
	}

	return nil

}

func (c *Client) Leave() error {

	request := &leavegroup.Request{
		GroupID:  c.groupID,
		MemberID: c.memberID,
	}

	if err := protocol.WriteRequest(c.conn, 2, 0, c.clientID, request); err != nil {
		return err
	}

	if _, msg, err := protocol.ReadResponse(c.conn, protocol.LeaveGroup, 2); err != nil {
		return err
	} else {
		response := msg.(*leavegroup.Response)
		if response.ErrorCode != 0 {
			err = kafka.Error(response.ErrorCode)
			return err
		}
	}

	return nil

}

func (c *Client) Heartbeat() {

	c.heartbeating.Store(true)
	ticker := time.NewTicker(5 * time.Second)

	for {
		select {
		case <-c.stopHeartbeat:
			slog.Info("terminated heartbeat goroutine")
			return
		case <-ticker.C:
			{
				request := &heartbeat.Request{
					GroupID:      c.groupID,
					GenerationID: c.generationID,
					MemberID:     c.memberID,
				}

				if err := protocol.WriteRequest(c.conn, 0, 0, c.clientID, request); err != nil {
					c.chErr <- err
					return
				}

				if _, msg, err := protocol.ReadResponse(c.conn, protocol.Heartbeat, 0); err != nil {
					c.chErr <- err
					return
				} else {
					response, ok := msg.(*heartbeat.Response)

					if !ok {
						slog.Error("not a heatbeat response")
						c.chErr <- errors.New("not a heatbeat response")
						return
					}

					slog.Debug("heartbeat", "member", c.memberID, "code", response.ErrorCode)

					switch response.ErrorCode {
					case 0:
						//
					case 27: // REBALANCE_IN_PROGRESS
						slog.Info("rebalancing in progress")
						if err := c.Join(); err != nil {
							slog.Error("cannot rejoin the group", "err", err)
						}
					case 25: // UNKNOWN MEMBER
						c.chErr <- errors.New("unknown member")
					default:
						c.chErr <- fmt.Errorf("error code: %d", response.ErrorCode)
					}
				}

			}
		}
	}
}

func (c *Client) Close() {
	c.stopHeartbeat <- struct{}{}
	c.done <- struct{}{}
}
