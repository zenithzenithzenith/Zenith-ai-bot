from enum import Enum
from dataclasses import dataclass, field
from datetime import datetime, timezone
import threading
from typing import Dict, Optional

class TaskState(Enum):
    PENDING   = "pending"
    RUNNING   = "running"
    SUCCESS   = "success"
    FAILED    = "failed"
    CANCELLED = "cancelled"
    RETRYING  = "retrying"

@dataclass
class TaskContext:
    run_id: str
    state: TaskState = TaskState.PENDING
    retry_count: int = 0
    max_retries: int = 3
    started_at: datetime = None
    finished_at: datetime = None
    error: str = ""
    result: dict = field(default_factory=dict)
    
    # Extra fields for workflow execution status tracking
    stage: str = ""
    progress: int = 0
    message: str = ""

    def transition(self, new_state: TaskState):
        """合法转换检查，非法转换抛 ValueError"""
        VALID = {
            TaskState.PENDING:   {TaskState.RUNNING, TaskState.CANCELLED},
            TaskState.RUNNING:   {TaskState.SUCCESS, TaskState.FAILED, TaskState.CANCELLED},
            TaskState.FAILED:    {TaskState.RETRYING, TaskState.CANCELLED},
            TaskState.RETRYING:  {TaskState.RUNNING},
        }
        allowed = VALID.get(self.state, set())
        if new_state not in allowed:
            raise ValueError(f"Invalid state transition from {self.state} to {new_state}")
        
        self.state = new_state
        if new_state == TaskState.RUNNING:
            if not self.started_at:
                self.started_at = datetime.now(timezone.utc)
        elif new_state == TaskState.RETRYING:
            self.retry_count += 1
        elif new_state in {TaskState.SUCCESS, TaskState.FAILED, TaskState.CANCELLED}:
            self.finished_at = datetime.now(timezone.utc)

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "status": self.state.value,
            "state": self.state.value,
            "retry_count": self.retry_count,
            "max_retries": self.max_retries,
            "started_at": self.started_at.isoformat() if self.started_at else "",
            "finished_at": self.finished_at.isoformat() if self.finished_at else "",
            "error": self.error,
            "stage": self.stage,
            "progress": self.progress,
            "message": self.message,
            "result": self.result,
        }

class TaskFSMRegistry:
    def __init__(self):
        self._lock = threading.Lock()
        self._tasks: Dict[str, TaskContext] = {}

    def get(self, run_id: str) -> Optional[TaskContext]:
        with self._lock:
            return self._tasks.get(run_id)

    def set(self, run_id: str, context: TaskContext) -> None:
        with self._lock:
            self._tasks[run_id] = context

    def pop(self, run_id: str, default=None) -> Optional[TaskContext]:
        with self._lock:
            return self._tasks.pop(run_id, default)

    def __contains__(self, run_id: str) -> bool:
        with self._lock:
            return run_id in self._tasks

    def items(self):
        with self._lock:
            return list(self._tasks.items())

    def is_any_running(self) -> bool:
        with self._lock:
            return any(
                ctx.state in {TaskState.RUNNING, TaskState.RETRYING}
                for ctx in self._tasks.values()
            )

    def try_acquire_run(self, run_id: str, max_retries: int = 3) -> Optional[TaskContext]:
        """Atomically checks if any task is running/retrying. 
        If not, registers a new PENDING task context and returns it.
        Otherwise, returns None.
        """
        with self._lock:
            if any(ctx.state in {TaskState.RUNNING, TaskState.RETRYING} for ctx in self._tasks.values()):
                return None
            context = TaskContext(run_id=run_id, max_retries=max_retries, state=TaskState.PENDING)
            self._tasks[run_id] = context
            return context
