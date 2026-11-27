# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

import json
import re

from django.db.models import Q
from django.http import StreamingHttpResponse
from drf_spectacular.types import OpenApiTypes
from drf_spectacular.utils import OpenApiParameter, OpenApiResponse, extend_schema
from redis.asyncio import Redis
from rest_framework.exceptions import PermissionDenied, ValidationError
from rest_framework.renderers import JSONRenderer

from plane.api.middleware.api_authentication import APIKeyAuthentication
from plane.api.views.base import BaseAPIView
from plane.api.views.issue import visible_issue_q
from plane.bgtasks.agent_notification_task import agent_notification_stream_key
from plane.db.models import BotTypeEnum, Issue, IssueComment, WorkspaceMember
from plane.events.stream import event_selection, start_positions, stream_events
from plane.settings.redis import redis_instance


def stream_tokens(token, workspace_id, user_id):
    workspace_members = WorkspaceMember.objects.filter(workspace_id=workspace_id, is_active=True).values("member_id")
    return APIKeyAuthentication.active_tokens().filter(
        Q(workspace_id=workspace_id) | Q(workspace_id__isnull=True),
        token=token,
        user_id=user_id,
        user_id__in=workspace_members,
        user__is_bot=True,
        user__bot_type=BotTypeEnum.AGENT,
    )


async def stream_notifications(token, workspace_id, user, cursor):
    key = agent_notification_stream_key(workspace_id, user.id)
    async with redis_instance(client_class=Redis) as redis:
        yield ": connected\n\n"
        while True:
            batches = await redis.xread({key: cursor}, count=100, block=15000)
            if not await stream_tokens(token, workspace_id, user.id).aexists():
                return
            if not batches:
                yield ": heartbeat\n\n"
                continue

            _, entries = batches[0]
            events = [(event_id.decode("ascii"), json.loads(fields[b"data"])) for event_id, fields in entries]
            visible_issues = Issue.objects.filter(visible_issue_q(user)).values("pk")
            comments = IssueComment.objects.filter(
                pk__in=[event["comment_id"] for _, event in events],
                workspace_id=workspace_id,
                project__archived_at__isnull=True,
                issue_id__in=visible_issues,
            ).values_list("pk", "project_id", "issue_id")
            visible_comments = {
                (str(pk), str(project_id), str(issue_id)) async for pk, project_id, issue_id in comments
            }

            for cursor, event in events:
                if (event["comment_id"], event["project_id"], event["issue_id"]) in visible_comments:
                    yield f"id: {cursor}\nevent: mention\ndata: {json.dumps(event)}\n\n"


class EventStreamRenderer(JSONRenderer):
    # The response writes its stream directly. DRF uses the renderer for negotiation.
    media_type = "text/event-stream"
    format = "sse"


class AgentNotificationStreamEndpoint(BaseAPIView):
    http_method_names = ["get", "options"]
    renderer_classes = [JSONRenderer, EventStreamRenderer]

    @extend_schema(
        operation_id="stream_agent_notifications",
        tags=["Notifications"],
        description="Stream events for the authenticated agent. Protocol 2 defaults to related events.",
        parameters=[
            OpenApiParameter("Last-Event-ID", str, OpenApiParameter.HEADER, required=False),
            OpenApiParameter("protocol", str, required=False, enum=["1", "2"]),
            OpenApiParameter("level", str, required=False, enum=["related", "project", "workspace"]),
            OpenApiParameter("project_ids", str, required=False),
            OpenApiParameter("types", str, required=False),
        ],
        responses={(200, "text/event-stream"): OpenApiResponse(response=OpenApiTypes.STR)},
    )
    def get(self, request, slug):
        workspace_id = (
            WorkspaceMember.objects.filter(workspace__slug=slug, member=request.user, is_active=True)
            .values_list("workspace_id", flat=True)
            .first()
        )
        if workspace_id is None or not stream_tokens(request.auth, workspace_id, request.user.id).exists():
            raise PermissionDenied()

        params = request.query_params
        has_selection = any(key in params for key in ("level", "project_ids", "types"))
        protocol = params.get("protocol", "2" if has_selection else "1")
        cursor = request.headers.get("Last-Event-ID")
        if protocol == "2":
            selection = event_selection(request, workspace_id)
            positions = start_positions(selection, cursor)
            authorized = stream_tokens(request.auth, workspace_id, request.user.id).aexists
            content = stream_events(selection, positions, request.user, authorized)
        elif protocol == "1" and not has_selection:
            cursor = cursor or "0-0"
            if not re.fullmatch(r"[0-9]{1,20}-[0-9]{1,20}", cursor) or any(
                int(part) > 2**64 - 1 for part in cursor.split("-")
            ):
                raise ValidationError({"Last-Event-ID": "Invalid notification event ID."})
            content = stream_notifications(request.auth, workspace_id, request.user, cursor)
        else:
            raise ValidationError({"protocol": "Use protocol 2 for event subscriptions."})

        response = StreamingHttpResponse(content, content_type="text/event-stream")
        response["Cache-Control"] = "no-cache, no-transform"
        response["Content-Encoding"] = "identity"
        response["X-Accel-Buffering"] = "no"
        return response
