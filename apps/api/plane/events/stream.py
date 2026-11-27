# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

import asyncio
import json
from dataclasses import dataclass
from uuid import UUID

from asgiref.sync import sync_to_async
from django.core import signing
from django.db.models import Exists, OuterRef, Q
from rest_framework.exceptions import PermissionDenied, ValidationError

from plane.api.views.issue import visible_issue_q
from plane.db.models import Issue, IssueComment, PlaneEvent, PlaneEventRecipient, ProjectMember, WorkspaceMember
from plane.events.workitems import EVENT_TYPES
from plane.utils.permissions import ROLE


CURSOR_SALT = "plane.event-stream.v2"
BATCH_SIZE = 100
POLL_INTERVAL = 1
HEARTBEAT_POLLS = 15


@dataclass(frozen=True)
class EventSelection:
    workspace_id: UUID
    user_id: UUID
    level: str
    project_ids: tuple
    types: tuple

    @property
    def identity(self):
        return [str(self.workspace_id), str(self.user_id), list(self.types)]


def event_selection(request, workspace_id):
    level = request.query_params.get("level", "related")
    if level not in ("related", "project", "workspace"):
        raise ValidationError({"level": "Use related, project or workspace."})
    raw_projects = request.query_params.get("project_ids")
    if (level == "project") != bool(raw_projects):
        raise ValidationError({"project_ids": "Provide a comma-separated project list for the project level."})
    try:
        projects = tuple(sorted({UUID(value) for value in raw_projects.split(",")})) if raw_projects else ()
    except ValueError as exc:
        raise ValidationError({"project_ids": "Provide valid project IDs."}) from exc

    raw_types = request.query_params.get("types")
    types = tuple(sorted(set(raw_types.split(",")))) if raw_types is not None else ()
    if set(types) - EVENT_TYPES:
        raise ValidationError({"types": "One or more event types are unsupported."})
    user_id = request.user.pk
    if projects:
        visible_projects = ProjectMember.objects.filter(
            workspace_id=workspace_id,
            member_id=user_id,
            is_active=True,
            project_id__in=projects,
            project__archived_at__isnull=True,
            project__deleted_at__isnull=True,
        ).values_list("project_id", flat=True)
        if set(visible_projects) != set(projects):
            raise PermissionDenied()
    if level == "workspace" and not can_stream_workspace(workspace_id, user_id):
        raise PermissionDenied()
    return EventSelection(workspace_id, user_id, level, projects, types)


def can_stream_workspace(workspace_id, user_id):
    return WorkspaceMember.objects.filter(
        workspace_id=workspace_id, member_id=user_id, is_active=True, role__gte=ROLE.ADMIN.value
    ).exists()


def latest_position(workspace_id):
    return (
        PlaneEvent.objects.filter(workspace_id=workspace_id).order_by("-pk").values_list("pk", flat=True).first() or 0
    )


def start_positions(selection, cursor):
    previous = {}
    if cursor:
        try:
            identity, previous = signing.loads(cursor, salt=CURSOR_SALT)
            if identity != selection.identity or not isinstance(previous, dict):
                raise ValueError
        except (signing.BadSignature, TypeError, ValueError) as exc:
            raise ValidationError(
                {"Last-Event-ID": "Invalid cursor for this agent, workspace or event filter."}
            ) from exc
    head = latest_position(selection.workspace_id)
    positions = {"related": previous.get("related", head)}
    if selection.level == "project":
        for project_id in selection.project_ids:
            key = f"project:{project_id}"
            positions[key] = previous.get(key, previous.get("workspace", head))
    elif selection.level == "workspace":
        positions["workspace"] = previous.get("workspace", head)
        positions.update({key: value for key, value in previous.items() if key.startswith("project:")})
    return positions


def sse_frame(selection, positions, name, payload):
    cursor = signing.dumps([selection.identity, positions], salt=CURSOR_SALT, compress=True)
    return f"id: {cursor}\nevent: {name}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n"


def read_events(selection, positions, user):
    head = latest_position(selection.workspace_id)
    if head <= min(positions.values()):
        return [], {}, head
    event_filter = Q(pk__gt=positions["related"], related_to_user=True)
    for key, position in positions.items():
        if key.startswith("project:"):
            event_filter |= Q(pk__gt=position, project_id=key.removeprefix("project:"), targeted=False)
    if "workspace" in positions:
        event_filter |= Q(pk__gt=positions["workspace"], targeted=False)

    related = PlaneEventRecipient.objects.filter(event_id=OuterRef("pk"), user_id=selection.user_id)
    queryset = PlaneEvent.objects.filter(workspace_id=selection.workspace_id, pk__lte=head).alias(
        related_to_user=Exists(related)
    )
    if selection.types:
        queryset = queryset.filter(event_type__in=selection.types)
    events = list(queryset.filter(event_filter).order_by("pk")[:BATCH_SIZE])
    if not events:
        return [], {}, head

    visible = Issue.all_objects.filter(
        visible_issue_q(user),
        pk__in={event.issue_id for event in events},
        workspace_id=selection.workspace_id,
        project_id__in=ProjectMember.objects.filter(
            workspace_id=selection.workspace_id, member_id=selection.user_id, is_active=True
        ).values("project_id"),
        project__archived_at__isnull=True,
        project__deleted_at__isnull=True,
    ).values_list("id", "project_id", "deleted_at")
    visible_issues = {(issue_id, project_id): deleted_at for issue_id, project_id, deleted_at in visible}
    comments = IssueComment.all_objects.filter(
        pk__in={event.comment_id for event in events if event.comment_id is not None},
        workspace_id=selection.workspace_id,
    ).values_list("id", "issue_id", "project_id", "deleted_at")
    visible_comments = {
        (comment_id, issue_id, project_id): deleted_at for comment_id, issue_id, project_id, deleted_at in comments
    }
    reasons = dict(
        PlaneEventRecipient.objects.filter(event__in=events, user_id=selection.user_id).values_list(
            "event_id", "reasons"
        )
    )

    output = {}
    for event in events:
        issue_key = (event.issue_id, event.project_id)
        if issue_key not in visible_issues or (visible_issues[issue_key] and event.event_type != "workitem.deleted"):
            continue
        if event.comment_id:
            comment_key = (event.comment_id, event.issue_id, event.project_id)
            if comment_key not in visible_comments or (
                visible_comments[comment_key] and event.event_type != "workitem.comment.deleted"
            ):
                continue
        output[event.pk] = {
            "schema_version": 1,
            "event_id": str(event.event_id),
            "operation_id": str(event.operation_id),
            "resource_version": event.pk,
            "project_id": str(event.project_id),
            "issue_id": str(event.issue_id),
            "actor_id": str(event.actor_id) if event.actor_id else None,
            "occurred_at": event.occurred_at.isoformat(),
            "source": event.source,
            "related_by": reasons.get(event.pk, []),
            **event.data,
        }
        if event.comment_id:
            output[event.pk]["comment_id"] = str(event.comment_id)
    return events, output, head if len(events) < BATCH_SIZE else events[-1].pk


def advance_positions(positions, position):
    for scope, current in positions.items():
        positions[scope] = max(current, position)


async def stream_events(selection, positions, user, authorized):
    if not await authorized():
        return
    yield sse_frame(selection, positions, "stream.ready", {"level": selection.level})
    idle = 0
    while await authorized():
        if selection.level == "workspace" and not await sync_to_async(can_stream_workspace)(
            selection.workspace_id, selection.user_id
        ):
            return
        events, payloads, scanned_through = await sync_to_async(read_events)(selection, positions, user)
        if not events:
            advance_positions(positions, scanned_through)
            idle += 1
            if idle >= HEARTBEAT_POLLS:
                yield ": heartbeat\n\n"
                idle = 0
            await asyncio.sleep(POLL_INTERVAL)
            continue
        idle = 0
        last_emitted = None
        for event in events:
            advance_positions(positions, event.pk)
            if event.pk in payloads:
                yield sse_frame(selection, positions, event.event_type, payloads[event.pk])
                last_emitted = event.pk
        if last_emitted != events[-1].pk:
            advance_positions(positions, scanned_through)
            yield sse_frame(selection, positions, "stream.checkpoint", {})
        advance_positions(positions, scanned_through)
