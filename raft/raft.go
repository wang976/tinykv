// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import (
	"crypto/rand"
	"errors"
	"math/big"

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// None 是没有领导者时使用的占位节点 ID。
const None uint64 = 0

// StateType 表示节点在集群中的角色。
type StateType uint64

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
)

var stmap = [...]string{
	"StateFollower",
	"StateCandidate",
	"StateLeader",
}

func (st StateType) String() string {
	return stmap[uint64(st)]
}

// ErrProposalDropped 在提案因某些情况被忽略时返回，
// 以便通知提案发起者，使其尽早得知失败。
var ErrProposalDropped = errors.New("raft proposal dropped")

// Config 包含启动 raft 所需的参数。
type Config struct {
	// ID 是本地 raft 节点的标识，不能为 0。
	ID uint64

	// peers 包含 raft 集群中所有节点（包括自身）的 ID。
	// 它只能在启动新的 raft 集群时设置。
	// 从先前配置重启 raft 时，如果设置了 peers，就会触发 panic。
	// peers 是私有字段，目前仅用于测试。
	peers []uint64

	// ElectionTick 是两次选举之间需要经过的 Node.Tick 调用次数。
	// 也就是说，如果跟随者在经过 ElectionTick 个 tick 之前，
	// 没有收到当前任期领导者的任何消息，就会成为候选者并发起选举。
	// ElectionTick 必须大于 HeartbeatTick。
	// 建议设置 ElectionTick = 10 * HeartbeatTick，以避免不必要的领导者切换。
	ElectionTick int
	// HeartbeatTick 是两次心跳之间需要经过的 Node.Tick 调用次数。
	// 也就是说，领导者每经过 HeartbeatTick 个 tick 就发送一次心跳消息，
	// 以维持其领导地位。
	HeartbeatTick int

	// Storage 是 raft 使用的存储。raft 生成的日志条目和状态需要保存到存储中，
	// 并在需要时从 Storage 读取已持久化的条目和状态。
	// 重启时，raft 会从存储中读取先前的状态和配置。
	Storage Storage
	// Applied 是最后一个已应用条目的索引，只应在重启 raft 时设置。
	// raft 不会向应用返回索引小于或等于 Applied 的条目。
	// 如果重启时未设置 Applied，raft 可能会返回此前已应用过的条目。
	// 该配置的具体用法高度依赖于应用。
	Applied uint64
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}

	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}

	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}

	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}

	return nil
}

// Progress 表示领导者视角下某个跟随者的复制进度。
// 领导者维护所有跟随者的进度，并根据各自的进度向其发送日志条目。
type Progress struct {
	Match, Next uint64
}

type Raft struct {
	id uint64

	Term uint64
	Vote uint64

	// 日志。
	RaftLog *RaftLog

	// 各个节点的日志复制进度。
	Prs map[uint64]*Progress

	// 本节点的角色。
	State StateType

	// 投票记录。
	votes map[uint64]bool

	// 待发送的消息。
	msgs []pb.Message

	// 领导者的 ID。
	Lead uint64

	// 心跳发送间隔。
	heartbeatTimeout int
	// 选举间隔的基准值。
	electionTimeout int
	electionTick    int
	// 自上次达到 heartbeatTimeout 以来经过的 tick 数。
	// 只有领导者维护 heartbeatElapsed。
	heartbeatElapsed int
	// 节点为领导者或候选者时，表示自上次达到 electionTimeout 以来经过的 tick 数。
	// 节点为跟随者时，表示自上次达到 electionTimeout，
	// 或收到当前领导者的有效消息以来经过的 tick 数。
	electionElapsed int

	// leadTransferee 非零时，表示领导权转移目标节点的 ID。
	// 遵循 Raft 博士论文第 3.10 节定义的流程。
	// (https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)
	// （用于 3A 的领导权转移。）
	leadTransferee uint64

	// 同一时刻最多只能有一个待应用的配置变更（已在日志中，但尚未应用）。
	// 这一限制通过 PendingConfIndex 实现：如果存在待应用的配置变更，
	// 该字段的值会被设为大于或等于最新待应用配置变更的日志索引。
	// 只有当领导者的已应用索引大于该值时，才允许提出配置变更提案。
	// （用于 3A 的配置变更。）
	PendingConfIndex uint64
}

// newRaft 根据给定配置返回一个 raft 节点。
func newRaft(c *Config) *Raft {
	if err := c.validate(); err != nil {
		panic(err.Error())
	}
	// Your Code Here (2A).
	raftlog := newLog(c.Storage)

	// 随机的选举超时时间
	nBig, err := rand.Int(rand.Reader, big.NewInt(9))
	if err != nil {
		panic(err)
	}

	// 转换为 int64 并加 1，使范围变为 [1, 9]
	num := int(nBig.Int64() + 1)
	election_timeout := num + c.ElectionTick
	DEPrintf("election timeout: %d\n", election_timeout)

	// 填充 Prs
	prs := make(map[uint64]*Progress)
	for _, p := range c.peers {
		prs[p] = nil
	}

	return &Raft{
		id:               c.ID,
		Term:             0,
		Vote:             None,
		RaftLog:          raftlog,
		Prs:              prs,
		State:            StateFollower,
		Lead:             None,
		heartbeatTimeout: c.HeartbeatTick,
		electionTimeout:  election_timeout,
		electionTick:     c.ElectionTick,
		heartbeatElapsed: 0,
		electionElapsed:  0,
	}
}

// sendAppend 向指定节点发送追加日志的 RPC，其中包含新条目（如果有）
// 和当前已提交索引。如果发送了消息，则返回 true。
func (r *Raft) sendAppend(to uint64) bool {
	// Your Code Here (2A).
	msg := pb.Message{
		MsgType: pb.MessageType_MsgAppend,
		To:      to,
		From:    r.id,
		Term:    r.Term,
	}

	r.msgs = append(r.msgs, msg)
	return true
}

// sendHeartbeat 向指定节点发送心跳 RPC。
// -> 放在哪里? tick() 中?
func (r *Raft) sendHeartbeat(to uint64) {
	// Your Code Here (2A).
	// 先生成 MsgBeat 再有 MsgHeartbeat. 类似 MsgHub.
	msg := pb.Message{
		MsgType: pb.MessageType_MsgHeartbeat,
		To:      to,
		From:    r.id,
		Term:    r.Term,
	}

	r.msgs = append(r.msgs, msg)
}

// add: 发生请求投票 RPC
func (r *Raft) sendRequestVote(to uint64) {
	DEPrintf("%d 构造发送给 %d 的请求投票信息\n", r.id, to)
	msg := pb.Message{
		MsgType: pb.MessageType_MsgRequestVote,
		To:      to,
		From:    r.id,
		Term:    r.Term,
	}

	r.msgs = append(r.msgs, msg)
}

// tick 将内部逻辑时钟推进一个 tick。
func (r *Raft) tick() {
	// Your Code Here (2A).
	// 更新 Raft 中有 tick 有关的字段.  这里应该是自增.  需要根据身份来判断.
	if r.State == StateLeader {
		r.heartbeatElapsed++ // 心跳计时已经经过的 tick 数

		if r.heartbeatElapsed >= r.heartbeatTimeout {
			msg := pb.Message{
				MsgType: pb.MessageType_MsgBeat,
			}
			r.heartbeatElapsed = 0
			r.Step(msg)
		}
	} else {
		r.electionElapsed++ // 选举计时已经经过的 tick 数

		// 触发选举的逻辑也在这里? 还是在外部?
		if r.electionElapsed >= r.electionTimeout {
			// r.becomeCandidate() // 变态在 Step 内部

			// 选举超时, 启动新一轮选举
			msg := pb.Message{
				MsgType: pb.MessageType_MsgHup,
			}
			r.Step(msg)

			// 这里需要置0
			r.electionElapsed = 0

			// 随机选举超时时间
			nBig, err := rand.Int(rand.Reader, big.NewInt(9))
			if err != nil {
				panic(err)
			}

			// 转换为 int64 并加 1，使范围变为 [1, 9]
			num := int(nBig.Int64() + 1)
			r.electionTimeout = num + r.electionTick

		}
	}

}

// becomeFollower 将本节点的状态转换为跟随者。
func (r *Raft) becomeFollower(term uint64, lead uint64) {
	// Your Code Here (2A).
	r.State = StateFollower

	// 更改任期和领导者 ID
	// r.Term = term
	if term > r.Term {
		r.Term = term
		r.Vote = None
	}
	r.Lead = lead
}

// becomeCandidate 将本节点的状态转换为候选者。
func (r *Raft) becomeCandidate() {
	// Your Code Here (2A).
	// 必须由 跟随者 -> 候选者
	if r.State != StateLeader {
		r.State = StateCandidate

		// 增加任期并给自己投一票
		r.Term++

		r.Vote = r.id
		r.votes = make(map[uint64]bool, len(r.Prs)) // 每次重建
		r.votes[r.id] = true

		r.Lead = None

		// 当仅有一个节点时
		// 判断 false 个数
		count := 0
		for _, v := range r.votes {
			if v {
				count++
			}
		}

		DEPrintf("%d 得到的票数为: %d\n", r.id, count)

		if count > len(r.Prs)/2 {
			r.becomeLeader()
		}

		DEPrintf("%d(T=%d) 成为候选者, 准备发起投票\n", r.id, r.Term)
	}
}

// becomeLeader 将本节点的状态转换为领导者。
func (r *Raft) becomeLeader() {
	// Your Code Here (2A).
	// NOTE: 领导者应在自己的任期内提出一个空操作（noop）条目。
	if r.State == StateCandidate {
		DEPrintf("%d(T=%d) 成为领导者\n", r.id, r.Term)
		r.State = StateLeader
	}

	var oidx uint64
	if len(r.RaftLog.entries) != 0 {
		oidx = r.RaftLog.entries[len(r.RaftLog.entries)-1].Index
	} else {
		oidx = 0
	}
	// 提出一个空操作
	ety := pb.Entry{
		EntryType: 0,
		Term:      r.Term,
		Index:     oidx + 1,
	}
	// 这里可能有问题
	r.RaftLog.entries = append(r.RaftLog.entries, ety)

	// 初始化一些数据
	r.Lead = r.id
	r.heartbeatElapsed = 0

	// 清空投票信息. err: 任期变化才清空
	// r.Vote = None

	// 这里也要发生心跳吗
}

// Step 是消息处理的入口；需要处理哪些消息，
// 请参阅 eraftpb.proto 中的 MessageType。
func (r *Raft) Step(m pb.Message) error {
	// Your Code Here (2A).
	// fmt.Printf("%d 准备处理消息类型 %d\n", r.id, m.MsgType)
	switch r.State {
	case StateFollower:
		// 处理自身选举超时.
		if m.MsgType == pb.MessageType_MsgHup {
			r.becomeCandidate()
			// 产生发送其他节点的 MsgRequestVote
			for to := range r.Prs {
				if to != r.id {
					r.sendRequestVote(to)
				}
			}
		}
		// 处理心跳类型.
		if m.MsgType == pb.MessageType_MsgHeartbeat {
			// 向跟随者发生的心跳
			r.handleHeartbeat(m)
		}
		// 跟随者处理请求投票
		if m.MsgType == pb.MessageType_MsgRequestVote {
			// fmt.Printf("%d 处理请求投票RPC\n", r.id)
			r.handleRequestVote(m)
		}

		// 跟随者处理日志追加
		if m.MsgType == pb.MessageType_MsgAppend {
			r.handleAppendEntries(m)
		}
	case StateCandidate:

		// 候选者也要处理自身超时
		if m.MsgType == pb.MessageType_MsgHup {
			r.becomeCandidate()
			// fmt.Printf("%d 开始发送投票请求\n", r.id)
			// 产生发送其他节点的 MsgRequestVote
			for to := range r.Prs {
				if to != r.id {
					r.sendRequestVote(to)
				}
			}
		}

		// 候选者处理请求投票.
		if m.MsgType == pb.MessageType_MsgRequestVote {
			// fmt.Printf("%d 处理请求投票RPC\n", r.id)
			r.handleRequestVote(m)
		}

		// 处理心跳类型.
		if m.MsgType == pb.MessageType_MsgHeartbeat {
			// 向跟随者发生的心跳
			r.handleHeartbeat(m)
		}

		if m.MsgType == pb.MessageType_MsgRequestVoteResponse {
			// 处理请求投票的回复
			DEPrintf("%s %d 处理请求投票回复信息\n", r.State, r.id)
			r.handleRequestVoteResponse(m)
		}

		// 候选者处理日志追加
		if m.MsgType == pb.MessageType_MsgAppend {
			r.handleAppendEntries(m)
		}
	case StateLeader:
		// 领导者发送心跳.
		if m.MsgType == pb.MessageType_MsgBeat {
			for id := range r.Prs {
				if id != r.id {
					DEPrintf("%s %d 向 %d 发送心跳\n", r.State, r.id, id)
					r.sendHeartbeat(id)
				}
			}
		}

		DEPrintf("领导者 %d(T=%d) 收到投票请求 %d\n", r.id, r.Term, m.MsgType)
		if m.MsgType == pb.MessageType_MsgRequestVote {
			r.handleRequestVote(m)
		}

		// Raft 中只有一个领导者, 领导者不用处理心跳.  那分区呢? 所以还是要处理的.
		if m.MsgType == pb.MessageType_MsgHeartbeat {
			// 向跟随者发生的心跳
			r.handleHeartbeat(m)
		}

		// 领导者处理日志追加.  测试要求.  可能处理网络分区后的情形
		if m.MsgType == pb.MessageType_MsgAppend {
			r.handleAppendEntries(m)
		}

		// 仅领导者处理日志回复
		if m.MsgType == pb.MessageType_MsgAppendResponse {
			r.handleAppendResponse(m)
		}
	}
	return nil
}

// handleAppendEntries 处理 AppendEntries RPC 请求。
func (r *Raft) handleAppendEntries(m pb.Message) {
	// Your Code Here (2A).
	r.electionElapsed = 0
	msg := pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      r.id,
		From:    r.id,
	}

	if m.Term < r.Term {
		// 当前领导者是落后状态, 拒绝
		msg.Term = r.Term

		r.msgs = append(r.msgs, msg)
		return
	}

	if m.Term >= r.Term {
		r.Term = m.Term
		msg.Term = r.Term
		// 候选者退位: 任期大于等于当前任期, 就变为跟随者
		r.becomeFollower(m.Term, m.From)
	}
}

func (r *Raft) handleAppendResponse(m pb.Message) {
	if m.Term > r.Term {
		r.becomeFollower(m.Term, 0)
	}
}

// handleHeartbeat 处理 Heartbeat RPC 请求。
func (r *Raft) handleHeartbeat(m pb.Message) {
	// Your Code Here (2A).
	r.electionElapsed = 0

	DEPrintf("%s %d 处理心跳\n", r.State, r.id)

	// 可能要更新一些数据或进行一些判断处理
	if m.Term >= r.Term && r.State != StateFollower {
		r.becomeFollower(m.Term, m.From)
		return
	}
	r.Term = m.Term
}

// add: 处理请求投票 RPC
func (r *Raft) handleRequestVote(m pb.Message) {
	r.electionElapsed = 0
	// 先看任期, 任期相同看日志
	msg := pb.Message{
		MsgType: pb.MessageType_MsgRequestVoteResponse,
		To:      m.From,
		From:    r.id,
	}

	if m.Term < r.Term {
		// 直接拒绝
		msg.Term = r.Term
		msg.Reject = true

		DEPrintf("%d 不同意 %d 当领导者\n", r.id, m.From)

		r.msgs = append(r.msgs, msg)
		return
	}

	if m.Term > r.Term {
		// 任期大一定投票投票
		r.becomeFollower(m.Term, m.From)
		// 更新自己的信息
		r.Term = m.Term
		r.Vote = m.From

		// 回复
		msg.Term = r.Term
		msg.Reject = false

		DEPrintf("%d 同意 %d 当领导者\n", r.id, m.From)

		r.msgs = append(r.msgs, msg)

		return

	}

	if m.Term == r.Term {
		DEPrintf("- 任期相同 ")
		msg.Term = r.Term
		// 任期相同看是否投过票

		// 仅没投过票或收到已投票节点的再次请求再会
		if r.Vote == 0 || r.Vote == m.From {
			msg.Reject = false
			DEPrintf("-- %d 同意 %d 投票请求\n", r.id, m.From)
		} else {

			// 拒绝
			msg.Reject = true
			DEPrintf("-- %d 拒绝 %d 投票请求\n", r.id, m.From)
		}

		r.msgs = append(r.msgs, msg)

		// 比较日志
		// DEPrintf("任期相同, 比较日志\n")
	}
}

func (r *Raft) handleRequestVoteResponse(m pb.Message) {
	r.votes[m.From] = !m.Reject // Reject 为 false 表示投票
	if m.Reject && r.Term < m.Term {
		// 有任期更大的候选者或领导人, 故转为跟随者
		r.becomeFollower(m.Term, m.From)
		return
	}

	// fmt.Printf("准备统计票数\n")

	if r.State == StateCandidate {
		// 判断 true 个数
		count := 0
		for _, v := range r.votes {
			if v {
				count++
			}
		}

		DEPrintf("%d 得到的票数为: %d\n", r.id, count)

		if count > len(r.Prs)/2 {
			r.becomeLeader()
		}
	}
}

// handleSnapshot 处理 Snapshot RPC 请求。
func (r *Raft) handleSnapshot(m pb.Message) {
	// Your Code Here (2C).
}

// addNode 向 raft 组中添加一个新节点。
func (r *Raft) addNode(id uint64) {
	// Your Code Here (3A).
}

// removeNode 从 raft 组中移除一个节点。
func (r *Raft) removeNode(id uint64) {
	// Your Code Here (3A).
}
