# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

import json
from uuid import UUID

from celery import shared_task
from redis.exceptions import RedisError

from plane.bgtasks.notification_task import get_new_comment_mentions
from plane.db.models import BotTypeEnum, IssueActivity, ProjectMember, WorkspaceMember
from plane.settings.redis import redis_instance


STREAM_MAX_LENGTH = 1000
STREAM_TTL = 7 * 24 * 60 * 60


def agent_notification_stream_key(workspace_id, user_id):
    return f"plane:agent-notifications:{workspace_id}:{user_id}"


@shared_task(autoretry_for=(RedisError,), retry_backoff=True)
def publish_comment_mentions(activity_id):
    activity = IssueActivity.objects.filter(
        pk=activity_id,
        field="comment",
        verb__in=("created", "updated"),
        issue__isnull=False,
        issue_comment__isnull=False,
        issue_comment__deleted_at__isnull=True,
    ).first()
    if activity is None:
        return

    mentioned_ids = set()
    for value in get_new_comment_mentions(activity.new_value, activity.old_value):
        try:
            mentioned_ids.add(UUID(value))
        except ValueError:
            continue
    mentioned_ids.discard(activity.actor_id)
    if not mentioned_ids:
        return

    workspace_members = WorkspaceMember.objects.filter(workspace_id=activity.workspace_id, is_active=True).values(
        "member_id"
    )
    recipients = list(
        ProjectMember.objects.filter(
            project_id=activity.project_id,
            workspace_id=activity.workspace_id,
            is_active=True,
            member_id__in=mentioned_ids,
            member__is_active=True,
            member__is_bot=True,
            member__bot_type=BotTypeEnum.AGENT,
        )
        .filter(member_id__in=workspace_members)
        .values_list("member_id", flat=True)
        .distinct()
    )
    if not recipients:
        return

    payload = json.dumps(
        {
            "activity_id": str(activity.id),
            "project_id": str(activity.project_id),
            "issue_id": str(activity.issue_id),
            "comment_id": str(activity.issue_comment_id),
            "actor_id": str(activity.actor_id) if activity.actor_id else None,
        }
    )
    with redis_instance() as redis:
        for recipient in recipients:
            key = agent_notification_stream_key(activity.workspace_id, recipient)
            delivery_key = f"{key}:delivered:{activity.id}"
            with redis.pipeline() as pipe:
                pipe.watch(delivery_key)
                if pipe.exists(delivery_key):
                    continue
                pipe.multi()
                pipe.xadd(key, {"data": payload}, maxlen=STREAM_MAX_LENGTH, approximate=False)
                pipe.expire(key, STREAM_TTL)
                pipe.set(delivery_key, "1", ex=STREAM_TTL)
                pipe.execute()
