"""
db/models.py — SQLAlchemy 2.0 ORM 模型定义

Article：替代 sent_articles.json，存储已推送文章去重记录。
RunRecord：替代 run_history.json，存储每次工作流运行记录。
"""

import enum
import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    Column,
    DateTime,
    Enum,
    Integer,
    JSON,
    LargeBinary,
    String,
    Text,
    Index,
)
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """所有 ORM 模型的声明式基类"""
    pass


# ---- Enum 定义 ----

class TierEnum(str, enum.Enum):
    """文章分级"""
    T1 = "T1"
    T2 = "T2"


class RunStatusEnum(str, enum.Enum):
    """工作流运行状态"""
    pending = "pending"
    running = "running"
    success = "success"
    failed = "failed"
    cancelled = "cancelled"
    retrying = "retrying"
    skipped = "skipped"
    no_content = "no_content"
    error = "error"


# ---- Article 模型 ----

class Article(Base):
    """已推送文章记录（替代 sent_articles.json）"""

    __tablename__ = "articles"

    id = Column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid.uuid4()),
        comment="UUID 主键",
    )
    url = Column(
        String(2048),
        unique=True,
        nullable=False,
        index=True,
        comment="文章 URL（去重唯一键）",
    )
    title = Column(
        String(1024),
        nullable=False,
        default="",
        comment="文章标题",
    )
    tier = Column(
        Enum(TierEnum, native_enum=False, length=4),
        nullable=False,
        default=TierEnum.T2,
        comment="文章分级 T1/T2",
    )
    source = Column(
        String(256),
        nullable=False,
        default="",
        comment="来源信源名称",
    )
    status = Column(
        String(32),
        nullable=True,
        default="OK",
        comment="文章处理状态 OK/SKIP/FAILED",
    )
    pushed_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="推送时间（UTC）",
    )
    run_id = Column(
        String(64),
        nullable=True,
        index=True,
        comment="所属运行批次 ID",
    )
    content_hash = Column(
        String(32),
        nullable=True,
        comment="正文 MD5 哈希（语义去重预留）",
    )
    # UPGRADE-04: 标题向量语义去重
    embedding = Column(
        LargeBinary,
        nullable=True,
        comment="UPGRADE-04: 标题向量（float32 单位向量，语义去重用）",
    )
    embedding_model = Column(
        String(128),
        nullable=True,
        comment="UPGRADE-04: 生成 embedding 的模型名",
    )

    # 复合索引：按推送时间降序查询
    __table_args__ = (
        Index("ix_articles_pushed_at_desc", pushed_at.desc()),
    )

    def __repr__(self):
        return f"<Article(url='{self.url[:60]}...', tier={self.tier}, pushed_at={self.pushed_at})>"

    def to_dict(self) -> dict:
        """转换为字典，兼容现有 API 返回格式"""
        return {
            "id": self.id,
            "url": self.url,
            "title": self.title,
            "tier": self.tier.value if isinstance(self.tier, TierEnum) else self.tier,
            "source": self.source,
            "pushed_at": self.pushed_at.isoformat() if self.pushed_at else "",
            "run_id": self.run_id or "",
            "content_hash": self.content_hash or "",
        }


# ---- RunRecord 模型 ----

class RunRecord(Base):
    """工作流运行记录（替代 run_history.json）"""

    __tablename__ = "run_records"

    run_id = Column(
        String(64),
        primary_key=True,
        comment="运行批次 ID（ISO 时间戳格式）",
    )
    started_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="开始时间",
    )
    finished_at = Column(
        DateTime(timezone=True),
        nullable=True,
        comment="结束时间",
    )
    status = Column(
        Enum(RunStatusEnum, native_enum=False, length=16),
        nullable=False,
        default=RunStatusEnum.running,
        comment="运行状态",
    )
    articles_found = Column(
        Integer,
        nullable=False,
        default=0,
        comment="抓取到的文章总数",
    )
    articles_pushed = Column(
        Integer,
        nullable=False,
        default=0,
        comment="成功推送的文章数",
    )
    articles_skipped = Column(
        Integer,
        nullable=False,
        default=0,
        comment="跳过（去重/截断）的文章数",
    )
    error_message = Column(
        Text,
        nullable=True,
        comment="错误信息",
    )
    extra_json = Column(
        Text,
        nullable=True,
        comment="完整 result dict 的 JSON 序列化（token_usage、articles 等）",
    )
    llm_model = Column(
        String(128),
        default="",
        nullable=True,
        comment="本次运行使用的 LLM 模型",
    )
    total_tokens = Column(
        Integer,
        default=0,
        nullable=True,
        comment="本次运行总 token 数",
    )
    token_usage = Column(
        JSON,
        default=None,
        nullable=True,
        comment="分阶段 token 用量 JSON {stage1: {...}, stage2: {...}}",
    )

    # 索引：按开始时间降序查询
    __table_args__ = (
        Index("ix_run_records_started_at_desc", started_at.desc()),
    )

    def __repr__(self):
        return f"<RunRecord(run_id='{self.run_id}', status={self.status})>"

    def to_dict(self) -> dict:
        """转换为字典，兼容现有 /history API 返回格式"""
        import json as _json
        base = {
            "run_id": self.run_id,
            "started_at": self.started_at.isoformat() if self.started_at else "",
            "finished_at": self.finished_at.isoformat() if self.finished_at else "",
            "status": self.status.value if isinstance(self.status, RunStatusEnum) else self.status,
            "articles_found": self.articles_found,
            "articles_pushed": self.articles_pushed,
            "articles_skipped": self.articles_skipped,
            "error_message": self.error_message or "",
            "llm_model": self.llm_model or "default",
            "total_tokens": self.total_tokens or 0,
            "token_usage": self.token_usage or {
                "stage1": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
                "stage2": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
            },
        }
        # 将 extra_json 中的字段展开到顶层，兼容旧 /history 返回格式
        if self.extra_json:
            try:
                extra = _json.loads(self.extra_json)
                if isinstance(extra, dict):
                    base.update(extra)
            except Exception:
                pass
        return base


class FailedNotification(Base):
    """推送失败的通知记录（死信队列）"""

    __tablename__ = "failed_notifications"

    id = Column(
        Integer,
        primary_key=True,
        autoincrement=True,
        comment="自增主键",
    )
    run_id = Column(
        String(64),
        nullable=False,
        comment="运行批次 ID",
    )
    url = Column(
        String(2048),
        nullable=False,
        comment="文章 URL",
    )
    title = Column(
        String(1024),
        nullable=False,
        default="",
        comment="文章标题",
    )
    tier = Column(
        String(10),
        nullable=False,
        default="T2",
        comment="文章分级",
    )
    source = Column(
        String(256),
        nullable=False,
        default="",
        comment="信源名称",
    )
    body_text = Column(
        Text,
        nullable=True,
        comment="正文内容",
    )
    summary = Column(
        Text,
        nullable=True,
        comment="摘要内容",
    )
    failed_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="失败时间",
    )
    retry_count = Column(
        Integer,
        nullable=False,
        default=0,
        comment="重试次数",
    )

    def __repr__(self):
        return f"<FailedNotification(url='{self.url[:60]}...', run_id={self.run_id}, retry_count={self.retry_count})>"



class ConfigAuditLog(Base):
    """配置变更审计日志"""

    __tablename__ = "config_audit_logs"

    id = Column(
        Integer,
        primary_key=True,
        autoincrement=True,
        comment="主键 ID",
    )
    operator = Column(
        String(256),
        nullable=False,
        default="admin",
        comment="操作人 (如 IP 地址/Token 标识)",
    )
    changed_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="变更时间 (UTC)",
    )
    config_key = Column(
        String(256),
        nullable=False,
        comment="变更配置项",
    )
    old_value = Column(
        Text,
        nullable=True,
        comment="变更前的值",
    )
    new_value = Column(
        Text,
        nullable=True,
        comment="变更后的值",
    )

    def __repr__(self):
        return f"<ConfigAuditLog(key='{self.config_key}', old='{self.old_value}', new='{self.new_value}')>"

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "operator": self.operator,
            "changed_at": self.changed_at.isoformat() if self.changed_at else "",
            "config_key": self.config_key,
            "old_value": self.old_value or "",
            "new_value": self.new_value or "",
        }


class DbLock(Base):
    """数据库分布式锁"""
    __tablename__ = "db_locks"

    name = Column(
        String(64),
        primary_key=True,
        comment="锁名称",
    )
    acquired_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="获取时间",
    )
    expires_at = Column(
        DateTime(timezone=True),
        nullable=False,
        comment="过期时间",
    )

    def __repr__(self):
        return f"<DbLock(name='{self.name}', acquired_at={self.acquired_at}, expires_at={self.expires_at})>"

