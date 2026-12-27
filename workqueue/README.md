# workqueue

Go 实现的 Zephyr 风格 workqueue。队列由独立 goroutine 按 FIFO 执行 work；work 可以立即提交、延迟调度，或在 poll 事件就绪后触发。

Poll 不限于内置对象。任何实现了 `Pollable` 的类型都可以被 `Poll` 和 `PollWork` 等待。

## 与 Zephyr API 的对应关系

### 类型与接口

| Go 接口 | Go 实现 | Zephyr |
|---|---|---|
| `WorkQueue` | `*Queue` | `k_work_q` |
| `WorkItem` | `*Work` | `k_work` |
| `DelayableItem` | `*Delayable` | `k_work_delayable` |
| `TriggeredItem` | `*PollWork` | `k_work_poll` |
| `Poller` | `DefaultPoller` | `k_poll` |
| `PollSignal` | `*Signal` | `k_poll_signal` |
| `MessageQueue[T]` | `*MsgQ[T]` | `k_msgq`（配合 poll） |
| `Pollable` | 用户自定义类型、`*Signal`、`*MsgQ[T]` | poll 可等待对象 |
| `Waiter` | 包内 poll 等待者 | poll 等待回调 |

### WorkQueue

| Go | Zephyr |
|---|---|
| `NewQueue` / `Start` | `k_work_queue_init` / `k_work_queue_start` |
| `System` | `k_sys_work_q` |
| `Drain` | `k_work_queue_drain` |
| `Stop` | `k_work_queue_stop` |
| `Submit` | `k_work_submit_to_queue` |
| `Schedule` | `k_work_schedule_for_queue` |
| `Reschedule` | `k_work_reschedule_for_queue` |
| `SubmitPoll` | `k_work_poll_submit_to_queue` |

### WorkItem

| Go | Zephyr |
|---|---|
| `Init` | `k_work_init` |
| `Busy` | `k_work_busy_get` |
| `Pending` | `k_work_is_pending` |
| `Submit` | `k_work_submit` |
| `SubmitTo` | `k_work_submit_to_queue` |
| `Flush` | `k_work_flush` |
| `Cancel` | `k_work_cancel` |
| `CancelSync` | `k_work_cancel_sync` |

### DelayableItem

| Go | Zephyr |
|---|---|
| `Init` | `k_work_init_delayable` |
| `Busy` | `k_work_delayable_busy_get` |
| `Pending` | `k_work_delayable_is_pending` |
| `Schedule` | `k_work_schedule` |
| `ScheduleForQueue` | `k_work_schedule_for_queue` |
| `Reschedule` | `k_work_reschedule` |
| `RescheduleForQueue` | `k_work_reschedule_for_queue` |
| `Flush` | `k_work_flush_delayable` |
| `Cancel` | `k_work_cancel_delayable` |
| `CancelSync` | `k_work_cancel_delayable_sync` |
| `DelayableFromWork` | `k_work_delayable_from_work` |

### TriggeredItem

| Go | Zephyr |
|---|---|
| `Init` | `k_work_poll_init` |
| `Submit` | `k_work_poll_submit` |
| `SubmitTo` | `k_work_poll_submit_to_queue` |
| `Cancel` | `k_work_poll_cancel` |

### Poller / PollSignal / MessageQueue

| Go | Zephyr |
|---|---|
| `Poll` | `k_poll` |
| `Raise` | `k_poll_signal_raise` |
| `Reset` | `k_poll_signal_reset` |
| `Check` | `k_poll_signal_check` |
| `Put` | `k_msgq_put` |
| `Get` | `k_msgq_get` |

超时使用 `time.Duration`：`NoWait` 对应 `K_NO_WAIT`，`Forever` 对应 `K_FOREVER`。

包级函数（如 `Init`、`Submit`、`Schedule`、`SubmitPoll`）与上述方法语义相同，便于按 Zephyr 调用方式使用。
