// SPDX-License-Identifier: Apache-2.0

// Package workqueue implements a Zephyr-style workqueue: a dedicated goroutine
// runs submitted work items in FIFO order. Work can be submitted immediately,
// scheduled after a delay, or triggered when a poll event becomes ready.
//
// Poll events are not limited to built-in objects. Any type that implements
// Pollable can be waited on by Poll and PollWork, so applications can define
// their own readiness conditions.
package workqueue
