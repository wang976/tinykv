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

	transferElapsed int
	transferTimeout int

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
	if c.Applied != 0 {
		raftlog.applied = c.Applied
	}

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

	// 从 HardState 恢复 Term, Vote, Commit
	hardstate, configstate, _ := c.Storage.InitialState()
	raftlog.committed = hardstate.Commit

	if len(c.peers) != 0 {
		for _, p := range c.peers {
			prs[p] = &Progress{0, 1}
		}
	} else {
		// fmt.Println("使用 configstate 创建 prs, len=", len(configstate.Nodes))
		for _, p := range configstate.Nodes {
			prs[p] = &Progress{0, 1}
		}
	}

	pendingconfindex := uint64(0)
	for _, e := range raftlog.entries {
		if e.EntryType == pb.EntryType_EntryConfChange {
			pendingconfindex = e.Index
		}
	}

	return &Raft{
		id:               c.ID,
		Term:             hardstate.Term,
		Vote:             hardstate.Vote,
		RaftLog:          raftlog,
		Prs:              prs,
		State:            StateFollower,
		Lead:             None,
		heartbeatTimeout: c.HeartbeatTick,
		electionTimeout:  election_timeout,
		electionTick:     c.ElectionTick,
		heartbeatElapsed: 0,
		electionElapsed:  0,
		transferTimeout:  100,
		PendingConfIndex: pendingconfindex,
	}
}

// sendAppend 向指定节点发送追加日志的 RPC，其中包含新条目（如果有）
// 和当前已提交索引。如果发送了消息，则返回 true。
func (r *Raft) sendAppend(to uint64) bool {
	SnapPrintf("-> sendAppend 给 %d 发送追加日志\n", to)
	// Your Code Here (2A).
	msg := pb.Message{
		MsgType: pb.MessageType_MsgAppend,
		To:      to,
		From:    r.id,
		Term:    r.Term,
	}

	// index 是正确的, 但 r.RaftLog.entries 中不是全部元素
	baseidx, _ := r.RaftLog.storage.FirstIndex()

	if r.RaftLog.pendingSnapshot != nil {
		baseidx = r.RaftLog.pendingSnapshot.Metadata.Index + 1
	}

	// DLPrintf("begin sendAppend 1\n")
	// 添加需要发送的日志
	msg.Index = r.Prs[to].Next - 1 // prevLogIndex: 新日志前面哪个日志条目的索引
	if msg.Index < baseidx-1 {
		SnapPrintf("追加日志不行, 改为给 %d 发送快照\n", to)
		return r.sendSnapshot(to)

	}
	// msg.LogTerm = r.RaftLog.entries[msg.Index].Term // prevLogTerm:  新日志前面哪个日志条目的任期
	term, err := r.RaftLog.Term(msg.Index) // prevLogTerm:  新日志前面哪个日志条目的任期
	if err != nil {
		DLPrintf("-> Term() 函数错误\n")
		return false
	}
	msg.LogTerm = term

	// DLPrintf("begin sendAppend 2\n")

	// index 是正确的, 但 r.RaftLog.entries 中不是全部元素
	// baseidx, _ := r.RaftLog.storage.FirstIndex()
	// for i, _ := range r.RaftLog.entries[r.Prs[to].Next-baseidx:] {
	// 	msg.Entries = append(msg.Entries, &ety)  // 会重复使用同一个 ety 变量
	// }
	for i := r.Prs[to].Next - baseidx; i < uint64(len(r.RaftLog.entries)); i++ {
		msg.Entries = append(msg.Entries, &r.RaftLog.entries[i])
	}

	msg.Commit = r.RaftLog.committed

	DLPrintf("-> sendAppend %d 向 %d 发送追加日志信息 len = %d\n", r.id, to, len(msg.Entries))
	r.msgs = append(r.msgs, msg)
	return true
}

func (r *Raft) sendSnapshot(to uint64) bool {
	msg := pb.Message{
		MsgType: pb.MessageType_MsgSnapshot,
		To:      to,
		From:    r.id,
		Term:    r.Term,
	}

	snap, err := r.RaftLog.storage.Snapshot()
	if err != nil {
		return false
	}

	// r.Prs[to].Next = snap.Metadata.Index + 1  // 修改为复用追加日志回复

	msg.Snapshot = &snap

	r.msgs = append(r.msgs, msg)
	return false
}

// sendHeartbeat 向指定节点发送心跳 RPC。
// -> 放在哪里? tick() 中?
func (r *Raft) sendHeartbeat(to uint64) {
	DEPrintf("sendHeartbeat: %d[%s] 向 %d 发送心跳\n", r.id, r.State, to)
	// Your Code Here (2A).
	// 先生成 MsgBeat 再有 MsgHeartbeat. 类似 MsgHub.
	commit := min(r.Prs[to].Match, r.RaftLog.committed)
	msg := pb.Message{
		MsgType: pb.MessageType_MsgHeartbeat,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		Commit:  commit,
	}

	r.msgs = append(r.msgs, msg)
}

// add: 发生请求投票 RPC
func (r *Raft) sendRequestVote(to uint64) {
	DEPrintf("%d 构造发送给 %d 的请求投票信息\n", r.id, to)
	lastIndex := r.RaftLog.LastIndex()
	lterm, _ := r.RaftLog.Term(lastIndex)
	msg := pb.Message{
		MsgType: pb.MessageType_MsgRequestVote,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		LogTerm: lterm,
		Index:   lastIndex,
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
		// 为转移命令添加超时处理
		if r.leadTransferee != 0 {
			r.transferElapsed++
			if r.transferElapsed > r.transferTimeout {
				r.leadTransferee = 0
				r.transferElapsed = 0 // 其他 abort 也要置0
			}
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
	// 正常领导权转移路径
	r.leadTransferee = 0
	r.transferElapsed = 0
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

		// DEPrintf("%d 得到的票数为: %d\n", r.id, count)

		if count > len(r.Prs)/2 {
			r.becomeLeader()
		}

		DEPrintf("%d(T=%d) 成为候选者, 给自己投了一票并准备发起投票\n", r.id, r.Term)

		DLPrintf("节点 %d 的日志是:", r.id)
		for _, e := range r.RaftLog.entries {
			DLPrintf("[T=%d, I=%d]  ", e.Term, e.Index)
		}
		DLPrintf("\n")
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

	// var oidx uint64
	// if len(r.RaftLog.entries) != 0 {
	// 	oidx = r.RaftLog.entries[len(r.RaftLog.entries)-1].Index
	// } else {
	// 	oidx = 0
	// }
	// 提出一个空操作
	ety := pb.Entry{
		EntryType: 0,
		Term:      r.Term,
		Index:     r.RaftLog.LastIndex() + 1,
		Data:      nil,
	}
	// 这里可能有问题
	r.RaftLog.entries = append(r.RaftLog.entries, ety)

	// 初始化一些数据
	r.Lead = r.id
	r.heartbeatElapsed = 0

	for id := range r.Prs {
		np := Progress{}

		if id != r.id {
			np.Match = 0
			np.Next = r.RaftLog.LastIndex()
			r.Prs[id] = &np
			DLPrintf("初始化 %d 的 Match= %d, Next = %d\n", id, np.Match, np.Next)
		} else {
			np.Match = r.RaftLog.LastIndex()
			np.Next = np.Match + 1
			r.Prs[id] = &np
		}

	}

	// 继承 pending
	for _, e := range r.RaftLog.entries {
		if e.EntryType == pb.EntryType_EntryConfChange {
			r.PendingConfIndex = e.Index
		}
	}

	DLPrintf("初始化 %d 的 RaftLog.commited = %d\n", r.id, r.RaftLog.committed)

	DLPrintf("节点 %d 的日志是:", r.id)
	for _, e := range r.RaftLog.entries {
		DLPrintf("[T=%d, I=%d]  ", e.Term, e.Index)
	}
	DLPrintf("\n")

	// 清空投票信息. err: 任期变化才清空
	// r.Vote = None

	// 这里也要发生心跳吗
	// 立即广播 AppendEntries
	for to := range r.Prs {
		if to != r.id {
			r.sendAppend(to)
		}
	}

	r.pushCommitted()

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
			// 检查自身是否在集群中
			_, ok := r.Prs[r.id]
			if !ok {
				return nil // 也可创建一个新类型
			}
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

		// 跟随者处理上层发生的日志: 转发给领导者
		if m.MsgType == pb.MessageType_MsgPropose && r.Lead != 0 {
			msg := pb.Message{
				MsgType: pb.MessageType_MsgPropose,
				From:    r.id,
				To:      r.Lead,
				Entries: m.Entries,
			}

			r.msgs = append(r.msgs, msg)
		}

		// 处理 snapshot 消息
		if m.MsgType == pb.MessageType_MsgSnapshot {
			r.handleSnapshot(m)
		}

		// 跟随者收到 领导权转移 消息: 转发给 leader
		if m.MsgType == pb.MessageType_MsgTransferLeader {
			msg := pb.Message{
				MsgType: m.MsgType,
				To:      r.Lead,
				From:    m.From,
			}

			r.msgs = append(r.msgs, msg)
		}

		// 跟随者处理领导者发送的领导权转移
		if m.MsgType == pb.MessageType_MsgTimeoutNow {
			// 在本地通过 MsgHup 发起选举
			msg := pb.Message{
				MsgType: pb.MessageType_MsgHup,
			}
			r.Step(msg)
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

		// 处理 snapshot 消息
		if m.MsgType == pb.MessageType_MsgSnapshot {
			r.handleSnapshot(m)
		}
	case StateLeader:
		// 领导者发送心跳.
		if m.MsgType == pb.MessageType_MsgBeat {
			for id := range r.Prs {
				if id != r.id {
					r.sendHeartbeat(id)
				}
			}
		}

		if m.MsgType == pb.MessageType_MsgRequestVote {
			DEPrintf("领导者 %d(T=%d) 收到投票请求\n", r.id, r.Term)
			r.handleRequestVote(m)
		}

		// Raft 中只有一个领导者, 领导者不用处理心跳.  那分区呢? 所以还是要处理的.
		if m.MsgType == pb.MessageType_MsgHeartbeat {
			// 向跟随者发生的心跳
			r.handleHeartbeat(m)
		}

		// 处理心跳回复
		if m.MsgType == pb.MessageType_MsgHeartbeatResponse {
			r.handleHeartbeatResponse(m)

		}

		// 领导者处理日志追加.  测试要求.  可能处理网络分区后的情形
		if m.MsgType == pb.MessageType_MsgAppend {
			r.handleAppendEntries(m)
		}

		// 仅领导者处理日志回复
		if m.MsgType == pb.MessageType_MsgAppendResponse {
			DLPrintf("%d[%s] 处理 %d 日志追加回复\n", r.id, r.State, m.From)
			r.handleAppendResponse(m)
		}

		// 领导者处理上层的命令日志
		if m.MsgType == pb.MessageType_MsgPropose && r.leadTransferee == 0 {
			DLPrintf("=====处理上层请求 %d Leader 追加日志长度为 %d======\n", r.id, len(m.Entries))

			cc_count := 0
			for _, e := range m.Entries {
				if e.EntryType == pb.EntryType_EntryConfChange {
					cc_count++
				}
			}

			if cc_count > 1 {
				// 全部拒绝
				return errors.New("too many cce")
			}

			if cc_count == 1 && r.PendingConfIndex > r.RaftLog.applied {
				return errors.New("already had pendingconfindex and not apllied")
			}

			// if cc_count == 1 {
			// 	r.PendingConfIndex = r.RaftLog.LastIndex() + 1 // 在日志中, 位置不定
			// }

			// 此时, cc_count 为 1 或 0, 且能安全加入
			// 首先加入自己的日志中
			for i := 0; i < len(m.Entries); i++ {
				e := m.Entries[i]
				e.Index = r.RaftLog.LastIndex() + 1
				if e.EntryType == pb.EntryType_EntryConfChange {
					r.PendingConfIndex = e.Index
				}
				e.Term = r.Term

				r.RaftLog.entries = append(r.RaftLog.entries, *e)
			}

			// 推进自身的 Prs 以及重新判断 commit
			// fmt.Println("r.Prs len = ", len(r.Prs))
			r.Prs[r.id].Match = r.RaftLog.LastIndex()
			r.Prs[r.id].Next = r.RaftLog.LastIndex() + 1
			r.pushCommitted()

			DLPrintf("此时 %d[%d] 的 RaftLog.commited = %d\n", r.id, r.State, r.RaftLog.committed)

			// 向跟随者发生追加日志
			for to := range r.Prs {
				if to != r.id {
					DEPrintf("propose to: %d\n", to)
					r.sendAppend(to)
				}
			}
		}

		// 领导者处理上层的 领导权转移 命令. 也可能来自于其他节点
		if m.MsgType == pb.MessageType_MsgTransferLeader {
			// 校验目标
			_, ok := r.Prs[m.From]
			if !ok || m.From == r.id {
				r.leadTransferee = 0
				r.electionElapsed = 0
				return nil
			}
			// 构造 Message 时使用的是 {From: transferee}
			r.leadTransferee = m.From
			// 领导者暂停接受新的 MsgPropose. 注意将 leadTransferee 值清空.
			r.handleTransferLeader(m)
		}
	}
	return nil
}

// 处理领导权转移
func (r *Raft) handleTransferLeader(m pb.Message) {
	// 检查节点是否存在
	p, ok := r.Prs[m.From]
	if !ok {
		return
	}
	// 检查日志进度
	if p.Match < r.RaftLog.LastIndex() {
		// 需要补齐日志, 走发送日志分支, 在 Response 中增加相应判断逻辑
		TransPrintf("TransferLeader: 需要补齐日志\n")
		r.sendAppend(r.leadTransferee)
		// time.Sleep(1000 * time.Millisecond)
		// r.msgs = append(r.msgs, m) // 下一次判断
		return
	}

	// 直接发送逻辑
	TransPrintf("TransferLeader: 让 %d 触发选举\n", m.From)
	// 触发选举
	msg := pb.Message{
		MsgType: pb.MessageType_MsgTimeoutNow,
		To:      m.From,
		From:    r.id,
	}

	r.msgs = append(r.msgs, msg)
}

// handleAppendEntries 处理 AppendEntries RPC 请求。
func (r *Raft) handleAppendEntries(m pb.Message) {
	// Your Code Here (2A).
	DLPrintf("节点%d(T=%d) 处理追加日志\n", r.id, r.Term)
	DLPrintf("m.Term=%d, m.Index= %d, m.LogTerm = %d\n", m.Term, m.Index, m.LogTerm)

	DLPrintf("节点 %d 的日志是:", r.id)
	for _, e := range r.RaftLog.entries {
		DLPrintf("[T=%d, I=%d]  ", e.Term, e.Index)
	}
	DLPrintf("\n")
	msg := pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      m.From,
		From:    r.id,
	}

	if m.Term < r.Term {
		// 当前领导者是落后状态, 拒绝
		msg.Reject = true
		msg.Term = r.Term

		r.msgs = append(r.msgs, msg)
		return
	}

	r.electionElapsed = 0
	if m.Term >= r.Term {
		// r.Term = m.Term  // fix: 后续 becomeFollower 中 Vote 都不会清除
		// msg.Term = r.Term
		// 候选者退位: 任期大于等于当前任期, 就变为跟随者
		r.becomeFollower(m.Term, m.From)

		r.Term = m.Term
		msg.Term = r.Term

		// if len(m.Entries) == 0 {
		// 	// 处理广播: 推进 commited
		// 	r.RaftLog.committed = max(m.Commit, r.RaftLog.committed)
		// 	return
		// }

		// 日志匹配
		curlastIndex := r.RaftLog.LastIndex()
		curlastTerm, _ := r.RaftLog.Term(curlastIndex)
		//索引和任期相同, 则此日志和之前的日志都相同
		term, err := r.RaftLog.Term(m.Index)

		if err != nil {
			// 第一次匹配:本地日志太短, 还没到这个索引
			DLPrintf("本地日志太短, 拒绝\n")
			// lastIndex < preLogIndex: 说明 Leader 中 Next 错误, 需要回退
			msg.Reject = true
			msg.Index = curlastIndex + 1 // fix: 修改为 "关于下一次 Next 的提示".
			msg.LogTerm = curlastTerm
			r.msgs = append(r.msgs, msg)

			return
		}

		if term == m.LogTerm {
			// 只有日志匹配才能继续判断日志
			DLPrintf("%d 日志匹配通过✅️, 开始寻找共同前缀\n", r.id)

			// if len(m.Entries) == 0 {
			// 	// 处理广播: 推进 commited
			// 	r.RaftLog.committed = max(m.Commit, r.RaftLog.committed)
			// 	msg.Reject = false
			// 	return
			// }

			// 第二次匹配: 比较新日志, 找共同前缀
			n := len(m.Entries)
			i := 0
			for ; i < n; i++ {
				tm, err := r.RaftLog.Term(m.Entries[i].Index)
				if err != nil {
					DLPrintf("直接追加日志\n")
					// 3. 本地还没有这条日志: 从这里接上 leader 发来的剩余条目
					// 说明 Follower 缺失日志, 追加缺失日志即可
					for _, e := range m.Entries[i:] {
						r.RaftLog.entries = append(r.RaftLog.entries, *e)
					}

					msg.Reject = false                // 表示全部添加
					msg.Index = r.RaftLog.LastIndex() // 让领导者更新 Prs

					newcommit := min(m.Commit, msg.Index)
					if newcommit >= r.RaftLog.committed {
						r.RaftLog.committed = newcommit
					}

					r.msgs = append(r.msgs, msg)
					return
				}
				if tm != m.Entries[i].Term {
					DLPrintf("需要先截断日志再追加\n")
					// 维护 stabled.  fix(把握正确语义): 冲突位置可能在 stabled 之后, 需维护正确索引.
					r.RaftLog.stabled = min(r.RaftLog.stabled, m.Entries[i].Index-1)
					// 2.本地已有条目, 但任期不同: 先从当前截断, 再接上 leader 发来的剩余条目
					baseidx, _ := r.RaftLog.storage.FirstIndex()
					idx := m.Entries[i].Index - baseidx
					r.RaftLog.entries = r.RaftLog.entries[:idx]
					for _, e := range m.Entries[i:] {
						r.RaftLog.entries = append(r.RaftLog.entries, *e)
					}

					msg.Reject = false                           // 表示全部添加
					msg.Index = m.Index + uint64(len(m.Entries)) // 让领导者更新 Prs

					newcommit := min(m.Commit, msg.Index)
					if newcommit >= r.RaftLog.committed {
						r.RaftLog.committed = newcommit
					}

					r.msgs = append(r.msgs, msg)
					return
				}

				// 1. 本地已有条目且任期相同: 继续看下一条
			}

			// 4. 请求中的条目都检查完了, 本地还有更长的后缀: 保留
			// i == n: 说明完全相同或Follower日志更多

			// 更新 commit
			// r.RaftLog.committed = min(m.Commit, r.RaftLog.LastIndex()) // 没有添加也就没必要更新

			// 回复
			msg.Reject = false                           // 表示全部添加
			msg.Index = m.Index + uint64(len(m.Entries)) // 让领导者更新 Prs

			// 空 Entries 可走此路径, 需要更新 commit
			lastNew := m.Index + uint64(len(m.Entries)) // 本次 Append 覆盖到的最后索引
			if m.Commit > r.RaftLog.committed {
				r.RaftLog.committed = min(m.Commit, lastNew)
			}

			DLPrintf(".....节点 %d 的 commited 推进为 %d\n", r.id, r.RaftLog.committed)

			r.msgs = append(r.msgs, msg)
			return
		}

		// 第一次匹配: 这个位置有日志, 但任期不同
		DLPrintf("%d 日志匹配不通过❌️\n", r.id)

		// 回复, 并告知领导者目前冲突的位置.  fix: 统一为关于下一次 Next 的提示.
		msg.Reject = true
		msg.Index = m.Index // fix: 当前位置冲突, 提示从前一个位置重新发送日志. m.Index 本身就是Next的前一个
		msg.LogTerm = term

		r.msgs = append(r.msgs, msg)
	}
}

func (r *Raft) handleAppendResponse(m pb.Message) {
	// 判断该节点是否被移除
	_, ok := r.Prs[m.From]
	if !ok {
		// 已被移除, 忽略整条消息
		return
	}

	if m.Term > r.Term {
		r.becomeFollower(m.Term, 0)
		return
	}

	if m.Term < r.Term {
		return
	}

	// 判断跟随者是否添加日志
	if m.Reject {
		// 拒绝, 说明日志太多, 重新发送.  bug: lastindex冲突时会与日志远远落后重复判断, 故要-1
		// fix: m.Index 表示期望从当前 Next 发送日志.
		// if r.Prs[m.From].Next-1 > m.Index {
		// 	// 跟随者远远落后, 更新 Next 并重新发送.  快速回退逻辑
		// 	DLPrintf("AppendResponse:  %d 的日志远远落后, 快速回退到跟随者LastIndex() = %d 重新发送\n", m.From, m.Index)
		// 	r.Prs[m.From].Next = m.Index + 1 // m.Index 是远远落后的最后一个日志, 应该用于 Match
		// 	r.sendAppend(m.From)
		// 	return
		// }

		// DLPrintf("AppendResponse: Leader 对 %d 的日志匹配不通过, 需要逐个回退\n", m.From)
		// r.Prs[m.From].Next--

		// fix: m.Index 在拒绝中表示 "关于下一次 Next 的提示"
		match := r.Prs[m.From].Match
		next := r.Prs[m.From].Next
		if m.Index < match+1 || m.Index >= next {
			return
		}
		r.Prs[m.From].Next = m.Index
		r.sendAppend(m.From)
	} else {
		DLPrintf("AppendResponse: %d 追加日志成功, m.Index = %d\n", m.From, m.Index)
		// 同意, 推进对应 Prs 信息
		// fix: 防止同一任期旧的响应直接降低 Match.  add: snapshot 也走此路径
		r.Prs[m.From].Match = max(r.Prs[m.From].Match, m.Index)
		r.Prs[m.From].Next = r.Prs[m.From].Match + 1

		// 判断是否发送 MsgTimeoutNow.  注: 只针对 leadTransferee 节点
		if r.leadTransferee != 0 && m.From == r.leadTransferee {
			p, ok := r.Prs[m.From]
			if !ok {
				return
			}
			// 检查日志进度
			if p.Match == r.RaftLog.LastIndex() {
				msg := pb.Message{
					MsgType: pb.MessageType_MsgTimeoutNow,
					To:      r.leadTransferee,
					From:    r.id,
				}
				r.msgs = append(r.msgs, msg)
			}

		}

		// 重算 commit, 根据 Prs.Next 推进
		r.pushCommitted()
	}
}

func (r *Raft) handleSnapshotResponse(m pb.Message) {
	if m.Snapshot != nil {
		r.Prs[m.From].Next = m.Index + 1
	}
}

// 计算领导者的 commit 是否需要推进
func (r *Raft) pushCommitted() {
	DLPrintf("pushCommitted: commited = %d, 尝试推进\n", r.RaftLog.committed)
	newcmt := r.RaftLog.committed
	for {
		newcmt++
		count := 0
		for _, p := range r.Prs {
			if p.Match >= newcmt {
				count++
			}
		}

		if count <= len(r.Prs)/2 {
			newcmt--
			break
		}
	}

	term, _ := r.RaftLog.Term(newcmt)
	if newcmt > r.RaftLog.committed && newcmt <= r.RaftLog.LastIndex() && term == r.Term {
		DLPrintf("%d[%s] 的 commited 变化: %d -> %d\n", r.id, r.State, r.RaftLog.committed, newcmt)
		DLPrintf("%d[%s] 的 applied = %d\n", r.id, r.State, r.RaftLog.applied)

		r.RaftLog.committed = newcmt

		// 广播
		// LogTerm 和 Index 应该以 commited 处日志为准
		DLPrintf("==> commited 推进, 发送广播 MsgAppend\n")
		logterm, _ := r.RaftLog.Term(newcmt)

		for to := range r.Prs {
			if to != r.id {
				msg := pb.Message{
					MsgType: pb.MessageType_MsgAppend,
					To:      to,
					From:    r.id,
					Term:    r.Term,
					LogTerm: logterm,
					Index:   r.RaftLog.committed,
					Commit:  r.RaftLog.committed,
				}

				r.msgs = append(r.msgs, msg)
			}
		}
	}
}

// handleHeartbeat 处理 Heartbeat RPC 请求。
func (r *Raft) handleHeartbeat(m pb.Message) {
	// Your Code Here (2A).
	r.electionElapsed = 0

	msg := pb.Message{
		MsgType: pb.MessageType_MsgHeartbeatResponse,
		To:      m.From,
		From:    r.id,
	}

	DEPrintf("== %d[%s] 处理心跳\n", r.id, r.State)

	if m.Term < r.Term {
		// 任期更旧
		msg.Term = r.Term

		r.msgs = append(r.msgs, msg)
		DEPrintf("== 任期更旧, 拒绝心跳\n")
		return
	}

	// 可能要更新一些数据或进行一些判断处理
	if m.Term >= r.Term {
		r.becomeFollower(m.Term, m.From)
		r.Term = m.Term

		// add: 推进 commit. 防止最后一次追加日志committed变更信息丢失.
		if m.Commit > r.RaftLog.committed {
			r.RaftLog.committed = min(m.Commit, r.RaftLog.LastIndex())
		}
		DEPrintf("== 接受心跳并回复\n")

		// 用 index 代替 committed ?
		msg.Commit = r.RaftLog.committed
		msg.Term = r.Term
		r.msgs = append(r.msgs, msg)
		return
	}
}

func (r *Raft) handleHeartbeatResponse(m pb.Message) {
	// 判断该节点是否被移除
	_, ok := r.Prs[m.From]
	if !ok {
		// 已被移除, 忽略整条消息
		return
	}

	DLPrintf("%d 处理 %d 的心跳回复", r.id, m.From)
	if m.Term > r.Term {
		r.becomeFollower(m.Term, 0)
		return
	}

	if m.Term < r.Term {
		// 说明是旧的消息, 不处理
		return
	}

	// 判断 commit.  fix: 没达成共识前, committed 都相同, 导致 Leader 中的新日志无法发送.
	// if m.Commit < r.RaftLog.committed {
	// 	DLPrintf("%d 的 committed 落后, 发送追加日志", r.id, m.From)
	// 	r.sendAppend(m.From)
	// }

	if r.State == StateLeader && r.Prs[m.From].Match < r.RaftLog.LastIndex() {
		DLPrintf("%d 的 committed 落后, 发送追加日志", m.From)
		r.sendAppend(m.From)
	}

}

// add: 处理请求投票 RPC
func (r *Raft) handleRequestVote(m pb.Message) {
	// r.electionElapsed = 0  // 应该在收到有效的当前领导者消息，或者实际授予投票时重置.
	// 先看任期, 任期相同看日志
	DEPrintf("节点 %d handleRequestVote: m.Term = %d, 节点%d Term = %d\n", r.id, m.Term, r.id, r.Term)

	DLPrintf("节点 %d 的日志是:", r.id)
	for _, e := range r.RaftLog.entries {
		DLPrintf("[T=%d, I=%d]  ", e.Term, e.Index)
	}
	DLPrintf("\n")

	DLPrintf("m.Index = %d, 投票情况为 T=%d(Vote=%d)\n", m.Index, r.Term, r.Vote)

	// 判断该节点是否被移除
	_, ok := r.Prs[m.From]
	if !ok {
		// 已被移除, 忽略整条消息
		return
	}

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
		// 任期大一定投票投票 ❌️ 任期大也要比较日志
		// 把 currentTerm 更新到 m.Term，清除上一任期的投票记录, 当前节点继续处于 follower 状态
		r.Term = m.Term
		r.Vote = 0
		r.becomeFollower(m.Term, None)

		// 比较日志: 先比较最后一条日志的任期, 任期相同再比较索引
		lastIndex := r.RaftLog.LastIndex()
		lastTerm, _ := r.RaftLog.Term(lastIndex)

		if m.LogTerm > lastTerm {
			// 候选人的日志更新, 日志检查通过
			r.electionElapsed = 0
			msg.Term = r.Term

			msg.Reject = false
			r.Vote = m.From

			DEPrintf("%d 同意候选人 %d 当领导者, 投票\n", r.id, m.From)

			r.msgs = append(r.msgs, msg)
			return
		}

		if m.LogTerm < lastTerm {
			// 候选人的日志更旧, 拒绝投票
			msg.Term = r.Term
			msg.Reject = true

			DEPrintf("%d 不同意候选人 %d 当领导者, 拒绝投票\n", r.id, m.From)

			r.msgs = append(r.msgs, msg)
			return
		}

		// 相等, 比较索引
		if m.Index >= lastIndex {
			// 至少和本地一样大, 同意投票
			r.electionElapsed = 0
			msg.Term = r.Term
			msg.Reject = false
			r.Vote = m.From

			DEPrintf("%d 同意候选人 %d 当领导者, 投票\n", r.id, m.From)

			r.msgs = append(r.msgs, msg)
			return
		}

		// 索引小于本地, 拒绝投票

		// 回复
		msg.Term = r.Term
		msg.Reject = true

		r.msgs = append(r.msgs, msg)
		return

	}

	if m.Term == r.Term {
		DEPrintf("- 任期相同\n")
		msg.Term = r.Term
		// 任期相同看是否投过票

		// 仅没投过票或收到已投票节点的再次请求再会
		if r.Vote == m.From {
			r.electionElapsed = 0 // ?? 这里呢
			DEPrintf(" -- %d 重复的节点 %d 投票, 继续同意\n", r.id, m.From)

			msg.Reject = false

			r.msgs = append(r.msgs, msg)
			return
		}

		if r.Vote != 0 {
			DEPrintf(" -- 已经投过票, 拒绝\n")
			msg.Reject = true

			DEPrintf("%d 已经投过票, 不同意候选人 %d 当领导者, 投票\n", r.id, m.From)

			r.msgs = append(r.msgs, msg)
			return
		}
		// 比较日志: 先比较最后一条日志的任期, 任期相同再比较索引
		lastIndex := r.RaftLog.LastIndex()
		lastTerm, _ := r.RaftLog.Term(lastIndex)

		DEPrintf(" -- 比较日志任期\n")

		if m.LogTerm > lastTerm {
			// 候选人的日志更新, 日志检查通过, 同意投票
			r.electionElapsed = 0
			msg.Reject = false
			r.Vote = m.From

			DEPrintf(" -- 日志任期检查通过: %d 同意候选人 %d 当领导者, 投票\n", r.id, m.From)

			r.msgs = append(r.msgs, msg)
			return
		}

		if m.LogTerm < lastTerm {
			// 候选人的日志更旧, 拒绝投票
			msg.Reject = true

			DEPrintf(" -- 日志任期检查不通过: %d 不同意候选人 %d 当领导者, 拒绝投票\n", r.id, m.From)

			r.msgs = append(r.msgs, msg)
			return
		}

		// 相等, 比较索引
		if m.Index >= lastIndex {
			// 至少和本地一样大, 同意投票
			r.electionElapsed = 0
			msg.Reject = false
			r.Vote = m.From

			DEPrintf(" -- 日志索引检查通过: %d 同意候选人 %d 当领导者, 投票\n", r.id, m.From)

			r.msgs = append(r.msgs, msg)
			return
		}

		// 索引小, 拒绝投票
		msg.Reject = true
		DEPrintf(" -- 日志索引检查不通过: %d 不同意候选人 %d 当领导者, 拒绝投票\n", r.id, m.From)
		r.msgs = append(r.msgs, msg)
	}
}

func (r *Raft) handleRequestVoteResponse(m pb.Message) {
	if r.Term < m.Term {
		// 有任期更大的候选者或领导人, 故转为跟随者
		r.becomeFollower(m.Term, None)
		return
	}

	if r.Term > m.Term {
		// fix: 避免旧任期的响应
		return
	}

	// 旧任期的投票响应.
	r.votes[m.From] = !m.Reject // Reject 为 false 表示投票

	// fmt.Printf("准备统计票数\n")

	if r.State == StateCandidate {
		// 判断 true 个数 + false
		agreecount := 0
		disagreect := 0
		for _, v := range r.votes {
			if v {
				agreecount++
			} else {
				disagreect++
			}
		}

		DEPrintf("%d 得到的同意票数为 %d, 拒绝票数为 %d\n", r.id, agreecount, disagreect)

		if agreecount > len(r.Prs)/2 {
			r.becomeLeader()
		}

		if disagreect > len(r.Prs)/2 {
			r.becomeFollower(r.Term, 0)
		}
	}
}

// handleSnapshot 处理 Snapshot RPC 请求。
func (r *Raft) handleSnapshot(m pb.Message) {
	// Your Code Here (2C).
	// doc: 仅从消息中的 eraftpb.SnapshotMetadata 恢复 Raft 内部状态，例如任期、提交索引和成员信息等.
	// if m.Term < r.Term {
	// 	return
	// }

	if m.Term > r.Term {
		// r.Term = m.Term
		// r.Vote = 0
		// 只有 leader 才会发送此消息类型
		r.becomeFollower(m.Term, m.From)
	}

	snap := m.Snapshot
	meta := snap.Metadata

	// index, err := r.RaftLog.storage.FirstIndex()
	// if err != nil {
	// 	return
	// }

	// 回复. 复用
	msg := pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
	}

	if meta.Index <= r.RaftLog.committed { // P1: 保证重复收到快照时仍能确认复制进度
		// 保持幂等, 回复
		msg.Reject = false
		msg.Index = r.RaftLog.committed // 需要考虑旧leader日志没有此节点新的情形

		r.msgs = append(r.msgs, msg)
		return
	}

	SnapPrintf("handleSnapshot: 节点 %d 开始处理 snapshot\n", r.id)
	// 添加到 RaftLog 中以供 Ready() 流程中使用.
	term, _ := r.RaftLog.Term(meta.Index)
	if term != meta.Term {
		// 后缀丢弃: 清空索引
		r.RaftLog.entries = r.RaftLog.entries[:0]
		r.RaftLog.stabled = meta.Index
	}
	r.RaftLog.pendingSnapshot = m.Snapshot // P1: 避免过期快照回滚已经应用的状态机

	// 恢复 Raft 内部状态, 包括 任期、提交索引 和 成员信息
	r.RaftLog.committed = max(r.RaftLog.committed, meta.Index)
	r.RaftLog.applied = max(r.RaftLog.applied, meta.Index)

	// 清理旧日志.  P1: 区分快照恢复与普通日志压缩的后缀保留条件
	SnapPrintf("节点 %d 清理旧日志, 调用 maybecompact\n", r.id)
	r.RaftLog.maybeCompact()
	r.RaftLog.stabled = max(r.RaftLog.stabled, meta.Index)

	SnapPrintf("日志状态: committed = %d, applied = %d, stabled = %d\n", r.RaftLog.committed, r.RaftLog.applied, r.RaftLog.stabled)

	prs := make(map[uint64]*Progress)
	for _, p := range meta.ConfState.Nodes {
		prs[p] = &Progress{0, 1}
	}

	r.Prs = prs

	// resnap := pb.Snapshot{
	// 	Metadata: &pb.SnapshotMetadata{
	// 		Index: meta.Index,
	// 	},
	// }

	// msg.Snapshot = &resnap

	msg.Index = meta.Index
	msg.Reject = false

	r.msgs = append(r.msgs, msg)
}

// addNode 向 raft 组中添加一个新节点。
func (r *Raft) addNode(id uint64) {
	// Your Code Here (3A).
	// 维护 prs

	TransPrintf("add节点 %d\n", id)

	if id == r.id {
		return
	}

	np := Progress{}
	np.Match = 0
	np.Next = r.RaftLog.LastIndex()

	r.Prs[id] = &np
}

// removeNode 从 raft 组中移除一个节点。
func (r *Raft) removeNode(id uint64) {
	// Your Code Here (3A).
	TransPrintf("remove节点 %d\n", id)
	delete(r.Prs, id)
	if r.id == id {
		r.leadTransferee = 0
		r.transferElapsed = 0
		if r.State == StateLeader {
			r.becomeFollower(r.Term, 0)
		}
	}

	// 若移除的是将要转移领导权的节点, 可立刻重置
	if id == r.leadTransferee {
		r.leadTransferee = 0
		r.transferElapsed = 0
	}
	r.pushCommitted()
}
