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
	"errors"

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// ErrStepLocalMsg 在尝试处理本地 Raft 消息时返回。
var ErrStepLocalMsg = errors.New("raft: cannot step raft local message")

// ErrStepPeerNotFound 在尝试处理响应消息时返回，
// 表示 raft.Prs 中找不到发送该响应的节点。
var ErrStepPeerNotFound = errors.New("raft: cannot step as peer not found")

// SoftState 包含易失状态，无需持久化到预写日志（WAL）。
type SoftState struct {
	Lead      uint64
	RaftState StateType
}

type HardState struct {
	Term   uint64
	Vote   uint64
	Commit uint64
}

// Ready 封装了可供读取、持久化、提交或发送给其他节点的日志条目和消息。
// Ready 的所有字段均为只读。
type Ready struct {
	// 节点当前的易失状态。
	// 如果没有更新，SoftState 为 nil。
	// 应用程序可以忽略 SoftState，无需保存它。
	*SoftState

	// 节点当前的状态，必须在发送 Messages 之前持久化。
	// 如果没有更新，HardState 为空状态。
	pb.HardState

	// Entries 包含必须在发送 Messages 之前持久化的日志条目。
	Entries []pb.Entry

	// Snapshot 是需要持久化的快照。
	Snapshot pb.Snapshot

	// CommittedEntries 包含需要应用到存储或状态机的日志条目。
	// 这些条目已经持久化。
	CommittedEntries []pb.Entry

	// Messages 包含必须在 Entries 持久化之后才能发送的消息。
	// 如果其中包含 MessageType_MsgSnapshot 消息，应用程序必须在快照被接收
	// 或传输失败时调用 ReportSnapshot，将结果报告给 Raft。
	Messages []pb.Message
}

// RawNode 封装了 Raft。
type RawNode struct {
	Raft *Raft
	// Your Data Here (2A).
	softstate *SoftState
	hardstate HardState
}

// NewRawNode 根据给定的配置和 Raft 节点列表返回一个新的 RawNode。
func NewRawNode(config *Config) (*RawNode, error) {
	// Your Code Here (2A).
	raft := newRaft(config)

	softstate := &SoftState{
		Lead:      raft.Lead,
		RaftState: raft.State,
	}

	hardstate := HardState{
		Term:   raft.Term,
		Vote:   raft.Vote,
		Commit: raft.RaftLog.committed,
	}
	rawnode := &RawNode{
		Raft:      raft,
		softstate: softstate,
		hardstate: hardstate,
	}
	return rawnode, nil
}

// Tick 将内部逻辑时钟推进一个时钟步长。
func (rn *RawNode) Tick() {
	rn.Raft.tick()
}

// Campaign 使当前 RawNode 进入候选者状态。
func (rn *RawNode) Campaign() error {
	return rn.Raft.Step(pb.Message{
		MsgType: pb.MessageType_MsgHup,
	})
}

// Propose 提议将数据追加到 Raft 日志。
func (rn *RawNode) Propose(data []byte) error {
	ent := pb.Entry{Data: data}
	return rn.Raft.Step(pb.Message{
		MsgType: pb.MessageType_MsgPropose,
		From:    rn.Raft.id,
		Entries: []*pb.Entry{&ent}})
}

// ProposeConfChange 提议变更集群配置。
func (rn *RawNode) ProposeConfChange(cc pb.ConfChange) error {
	// 将 pb.ConfChange 序列化为字节数组
	data, err := cc.Marshal()
	if err != nil {
		return err
	}
	// 构造类型为 EntryConfChange 的日志条目.  EntryType 只有两种
	ent := pb.Entry{EntryType: pb.EntryType_EntryConfChange, Data: data}
	// 通过 MsgPropose 将其提交给 Raft 模块处理
	return rn.Raft.Step(pb.Message{
		MsgType: pb.MessageType_MsgPropose,
		Entries: []*pb.Entry{&ent},
	})
}

// ApplyConfChange 在本地节点应用配置变更。
func (rn *RawNode) ApplyConfChange(cc pb.ConfChange) *pb.ConfState {
	if cc.NodeId == None {
		return &pb.ConfState{Nodes: nodes(rn.Raft)}
	}
	switch cc.ChangeType {
	case pb.ConfChangeType_AddNode:
		rn.Raft.addNode(cc.NodeId)
	case pb.ConfChangeType_RemoveNode:
		rn.Raft.removeNode(cc.NodeId)
	default:
		panic("unexpected conf type")
	}
	return &pb.ConfState{Nodes: nodes(rn.Raft)}
}

// Step 使用给定的消息推进状态机。
func (rn *RawNode) Step(m pb.Message) error {
	// 忽略意外从网络收到的本地消息。
	if IsLocalMsg(m.MsgType) {
		return ErrStepLocalMsg
	}
	if pr := rn.Raft.Prs[m.From]; pr != nil || !IsResponseMsg(m.MsgType) {
		return rn.Raft.Step(m)
	}
	return ErrStepPeerNotFound
}

// Ready 返回当前 RawNode 在调用时刻的状态。
func (rn *RawNode) Ready() Ready {
	SnapPrintf("返回 ready 以便接下来执行流程\n")
	// Your Code Here (2A).
	softstate := &SoftState{
		Lead:      rn.Raft.Lead,
		RaftState: rn.Raft.State,
	}
	// softstate 是否有更新
	if *rn.softstate == *softstate {
		softstate = nil
	}

	hard := HardState{
		Term:   rn.Raft.Term,
		Vote:   rn.Raft.Vote,
		Commit: rn.Raft.RaftLog.committed,
	}

	hardstate := pb.HardState{
		Term:   rn.Raft.Term,
		Vote:   rn.Raft.Vote,
		Commit: rn.Raft.RaftLog.committed,
	}

	if rn.hardstate == hard {
		hardstate = pb.HardState{}
	}

	ready := Ready{
		SoftState:        softstate,
		HardState:        hardstate,
		Entries:          rn.Raft.RaftLog.unstableEntries(),
		CommittedEntries: rn.Raft.RaftLog.nextEnts(),
		Messages:         rn.Raft.msgs,
	}

	// 添加 snapshot
	snap := rn.Raft.RaftLog.pendingSnapshot
	if snap != nil {
		ready.Snapshot = *snap
	}

	DRPrintf("Ready: Entries = %d , ComEntries = %d\n", ready.Entries, ready.CommittedEntries)

	return ready
}

// HasReady 检查是否有待处理的 Ready。
func (rn *RawNode) HasReady() bool {
	DRPrintf("HasReady: ")
	// Your Code Here (2A).

	softstate := &SoftState{
		Lead:      rn.Raft.Lead,
		RaftState: rn.Raft.State,
	}
	// softstate 是否有更新.  两个均不可能为 nil, 故可直接解引用
	if *rn.softstate != *softstate {
		return true
	}

	hardstate := HardState{
		Term:   rn.Raft.Term,
		Vote:   rn.Raft.Vote,
		Commit: rn.Raft.RaftLog.committed,
	}

	if rn.hardstate != hardstate {
		return true
	}

	if len(rn.Raft.RaftLog.unstableEntries()) != 0 {
		return true
	}

	if len(rn.Raft.RaftLog.nextEnts()) != 0 {
		return true
	}

	if len(rn.Raft.msgs) != 0 {
		return true
	}
	return false
}

// Advance 通知 RawNode，应用程序已完成对上一次 Ready 的应用和持久化。
func (rn *RawNode) Advance(rd Ready) {
	DRPrintf("advance: \n")
	// Your Code Here (2A).
	// 感觉用不到, 这是 RaftLog 中的状态, 在 handleSnapshot 就应该保证正确.
	// if rn.Raft.RaftLog.pendingSnapshot != nil {
	// 	meta := rn.Raft.RaftLog.pendingSnapshot.Metadata
	// 	rn.Raft.RaftLog.stabled = max(meta.Index, rn.Raft.RaftLog.stabled)
	// }
	if len(rd.Entries) != 0 {
		rn.Raft.RaftLog.stabled = rd.Entries[len(rd.Entries)-1].Index
	}
	if len(rd.CommittedEntries) != 0 {
		rn.Raft.RaftLog.applied = rd.CommittedEntries[len(rd.CommittedEntries)-1].Index
	}

	// rn.Raft.RaftLog.stabled += uint64(len(rd.Entries))
	// rn.Raft.RaftLog.applied += uint64(len(rd.CommittedEntries))

	// TODO 清空 r.msg, 有隐患
	rn.Raft.msgs = []pb.Message{}

	// 更新记录的 SoftState 和 HardState
	if rd.SoftState != nil {
		// 非空才记录
		rn.softstate = rd.SoftState
	}

	hard := HardState{
		// 非空才记录
		Term:   rd.HardState.Term,
		Vote:   rd.HardState.Vote,
		Commit: rd.HardState.Commit,
	}

	if hard != (HardState{}) {
		rn.hardstate = hard
	}

	rn.Raft.RaftLog.maybeCompact()
	rn.Raft.RaftLog.pendingSnapshot = nil // 日志已经处理, 清空

	SnapPrintf("一轮 ready 已完成\n")
}

// GetProgress 在本节点是领导者时，返回本节点及其他节点的 Progress。
func (rn *RawNode) GetProgress() map[uint64]Progress {
	prs := make(map[uint64]Progress)
	if rn.Raft.State == StateLeader {
		for id, p := range rn.Raft.Prs {
			prs[id] = *p
		}
	}
	return prs
}

// TransferLeader 尝试将领导权移交给指定节点。
func (rn *RawNode) TransferLeader(transferee uint64) {
	_ = rn.Raft.Step(pb.Message{MsgType: pb.MessageType_MsgTransferLeader, From: transferee})
}
