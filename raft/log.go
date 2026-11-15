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

import pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"

// RaftLog 管理日志条目，其结构如下：
//
//	snapshot/first.....applied....committed....stabled.....last
//	--------|------------------------------------------------|
//	                          log entries
//
// 为简化实现，RaftLog 应管理所有尚未被截断的日志条目。
type RaftLog struct {
	// storage 包含自上次快照以来所有已持久化的日志条目。
	storage Storage

	// committed 是已知在达到法定人数的节点上持久化的最高日志索引。
	committed uint64

	// applied 是已经通知应用程序应用到其状态机的最高日志索引。
	// 不变量：applied <= committed
	applied uint64

	// 索引 <= stabled 的日志条目已经持久化到 storage。
	// 该字段用于确定哪些日志尚未持久化到 storage。
	// 每次处理 Ready 时，都会包含尚未持久化的日志条目。
	stabled uint64

	// 所有尚未被压缩清理的日志条目。
	entries []pb.Entry

	// 接收到的尚未持久化的快照（如果有）。
	// （用于 2C。）
	pendingSnapshot *pb.Snapshot

	// Your Data Here (2A).
}

// newLog 返回使用给定 storage 的日志对象。
// 它将日志恢复到刚提交并应用最新快照时的状态。
func newLog(storage Storage) *RaftLog {
	// Your Code Here (2A).
	return &RaftLog{
		storage:   storage,
		committed: 0,
		applied:   0,
		stabled:   0,
		entries:   []pb.Entry{},
	}
}

// 需要在适当的时机压缩清理日志条目，例如 storage 压缩清理已持久化条目时，
// 以防止内存中的日志条目无限增长。
func (l *RaftLog) maybeCompact() {
	// Your Code Here (2C).
}

// allEntries 返回所有尚未被压缩清理的日志条目。
// 注意：返回值中不应包含任何占位条目（dummy entries）。
// 注意：这是需要实现的测试桩函数之一。
func (l *RaftLog) allEntries() []pb.Entry {
	// Your Code Here (2A).
	return nil
}

// unstableEntries 返回所有尚未持久化的日志条目。
func (l *RaftLog) unstableEntries() []pb.Entry {
	// Your Code Here (2A).
	return nil
}

// nextEnts 返回所有已提交但尚未应用的日志条目。
func (l *RaftLog) nextEnts() (ents []pb.Entry) {
	// Your Code Here (2A).
	return nil
}

// LastIndex 返回最后一条日志的索引。
func (l *RaftLog) LastIndex() uint64 {
	// Your Code Here (2A).
	return 0
}

// Term 返回给定索引处日志条目的任期。
func (l *RaftLog) Term(i uint64) (uint64, error) {
	// Your Code Here (2A).
	return 0, nil
}
