# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

import asyncio
import io
import json
from unittest.mock import patch
from uuid import uuid4

import pytest
from asgiref.sync import async_to_sync, sync_to_async
from asgiref.testing import ApplicationCommunicator
from django.core.asgi import get_asgi_application
from django.core.management import call_command
from rest_framework.test import APIClient

from plane.bgtasks.agent_notification_task import agent_notification_stream_key, publish_comment_mentions
from plane.bgtasks.issue_activities_task import issue_activity
from plane.db.models import (
    APIToken,
    BotTypeEnum,
    Issue,
    IssueActivity,
    IssueComment,
    Project,
    ProjectMember,
    State,
    User,
    WorkspaceMember,
)
from plane.settings.redis import redis_instance


@pytest.fixture
def project(workspace, create_user):
    project = Project.objects.create(workspace=workspace, name="Support", identifier="SUP")
    State.objects.create(project=project, name="Backlog", group="backlog", default=True)
    ProjectMember.objects.create(project=project, member=create_user, role=20)
    return project


@pytest.fixture
def agent_factory(workspace, project):
    def create(name):
        stdout = io.StringIO()
        call_command("create_agent", workspace.slug, name, "--project", str(project.id), stdout=stdout)
        result = json.loads(stdout.getvalue())
        agent = User.objects.get(pk=result["agent_id"])
        return agent, result["api_key"]

    return create


def mention(user):
    return f'<mention-component entity_name="user_mention" entity_identifier="{user.id}"></mention-component>'


@async_to_sync
async def first_event(response):
    chunks = response.streaming_content
    assert await anext(chunks) == b": connected\n\n"
    event = (await asyncio.wait_for(anext(chunks), timeout=3)).decode()
    event_id, event_type, data = event.splitlines()[:3]
    assert event_type == "event: mention"
    await chunks.aclose()
    return event_id.removeprefix("id: "), json.loads(data.removeprefix("data: "))


@pytest.mark.contract
@pytest.mark.django_db
class TestAgentNotificationStream:
    def test_comment_mentions_are_targeted_and_replayed(
        self, workspace, project, agent_factory, session_client, settings
    ):
        settings.WEB_URL = "http://testserver"
        agent, api_key = agent_factory("Triage Agent")
        other_agent, _ = agent_factory("Other Agent")
        issue = Issue.objects.create(project=project, name="A ticket")
        comment_url = f"/api/workspaces/{workspace.slug}/projects/{project.id}/issues/{issue.id}/comments/"
        stream_url = f"/api/v1/workspaces/{workspace.slug}/notifications/stream/"
        stream_key = agent_notification_stream_key(workspace.id, agent.id)
        other_stream_key = agent_notification_stream_key(workspace.id, other_agent.id)
        client = APIClient()
        client.credentials(HTTP_X_API_KEY=api_key)

        with (
            patch.object(issue_activity, "delay", side_effect=issue_activity.run),
            patch.object(publish_comment_mentions, "delay", side_effect=publish_comment_mentions.run),
            patch("plane.bgtasks.issue_activities_task.notifications.delay"),
            patch("plane.app.views.issue.comment.model_activity.delay"),
        ):
            first = session_client.post(comment_url, {"comment_html": mention(agent)}, format="json")
            assert first.status_code == 201
            update = session_client.patch(
                f"{comment_url}{first.data['id']}/", {"comment_html": mention(agent) + "<p>Extra</p>"}, format="json"
            )
            assert update.status_code == 200
            second = session_client.post(comment_url, {"comment_html": mention(agent)}, format="json")
            assert second.status_code == 201

        try:
            activity = IssueActivity.objects.get(issue_comment_id=first.data["id"], verb="created")
            publish_comment_mentions.run(str(activity.id))
            with redis_instance() as redis:
                assert redis.xlen(stream_key) == 2
                assert redis.xlen(other_stream_key) == 0

            response = client.get(stream_url, HTTP_ACCEPT="text/event-stream", HTTP_ACCEPT_ENCODING="gzip")
            assert response.status_code == 200
            assert response["Content-Type"] == "text/event-stream"
            assert response["Content-Encoding"] == "identity"
            cursor, event = first_event(response)
            assert event["comment_id"] == str(first.data["id"])
            assert event["issue_id"] == str(issue.id)
            assert "comment_html" not in event

            response = client.get(stream_url, HTTP_LAST_EVENT_ID=cursor)
            next_cursor, event = first_event(response)
            assert next_cursor != cursor
            assert event["comment_id"] == str(second.data["id"])
        finally:
            with redis_instance() as redis:
                redis.delete(stream_key, other_stream_key, *redis.scan_iter(f"{stream_key}:delivered:*"))

    def test_mention_search_includes_project_agents(self, workspace, project, agent_factory, session_client):
        agent, _ = agent_factory("Triage Agent")
        seed = User.objects.create(
            username="triage-seed",
            email=f"{uuid4()}@plane.so",
            display_name="Triage Seed",
            is_bot=True,
            bot_type=BotTypeEnum.WORKSPACE_SEED,
        )
        ProjectMember.objects.create(project=project, member=seed, role=15)

        response = session_client.get(
            f"/api/workspaces/{workspace.slug}/entity-search/",
            {"project_id": str(project.id), "query": "Triage", "query_type": "user_mention"},
        )
        assert response.status_code == 200
        results = {row["member__id"] for row in response.data["user_mention"]}
        assert agent.id in results
        assert seed.id not in results

    def test_requires_an_active_agent_with_workspace_access(self, workspace, agent_factory, api_key_client):
        agent, api_key = agent_factory("Triage Agent")
        url = f"/api/v1/workspaces/{workspace.slug}/notifications/stream/"

        assert api_key_client.get(url).status_code == 403
        client = APIClient()
        assert client.get(url).status_code in (401, 403)
        client.credentials(HTTP_X_API_KEY=api_key)
        assert client.get(url, HTTP_LAST_EVENT_ID="bad-cursor").status_code == 400
        assert client.get("/api/v1/workspaces/other-workspace/notifications/stream/").status_code == 403

        WorkspaceMember.objects.filter(workspace=workspace, member=agent).update(is_active=False)
        assert client.get(url).status_code == 403
        WorkspaceMember.objects.filter(workspace=workspace, member=agent).update(is_active=True)
        APIToken.objects.filter(user=agent).update(is_active=False)
        assert client.get(url).status_code in (401, 403)


@pytest.mark.contract
@pytest.mark.django_db(transaction=True)
def test_asgi_pushes_mentions_to_an_open_connection(workspace, project, agent_factory, create_user):
    agent, api_key = agent_factory("Triage Agent")
    issue = Issue.objects.create(project=project, name="A ticket")
    comment = IssueComment.objects.create(project=project, issue=issue, actor=create_user, comment_html=mention(agent))
    activity = IssueActivity.objects.create(
        project=project,
        issue=issue,
        issue_comment=comment,
        actor=create_user,
        field="comment",
        new_value=mention(agent),
    )

    @async_to_sync
    async def check_stream():
        connection = ApplicationCommunicator(
            get_asgi_application(),
            {
                "type": "http",
                "method": "GET",
                "scheme": "http",
                "path": f"/api/v1/workspaces/{workspace.slug}/notifications/stream/",
                "headers": [
                    (b"host", b"testserver"),
                    (b"x-api-key", api_key.encode()),
                    (b"accept", b"text/event-stream"),
                    (b"accept-encoding", b"gzip"),
                ],
            },
        )
        try:
            await connection.send_input({"type": "http.request"})
            response = await connection.receive_output(timeout=5)
            assert response["status"] == 200
            assert await connection.receive_output() == {
                "type": "http.response.body",
                "body": b": connected\n\n",
                "more_body": True,
            }

            await sync_to_async(publish_comment_mentions.run)(str(activity.id))
            event = await connection.receive_output(timeout=5)
            assert event["more_body"]
            assert b"event: mention\n" in event["body"]
            assert str(comment.id).encode() in event["body"]
            await connection.send_input({"type": "http.disconnect"})
        finally:
            await connection.wait()

    try:
        check_stream()
    finally:
        key = agent_notification_stream_key(workspace.id, agent.id)
        with redis_instance() as redis:
            redis.delete(key, f"{key}:delivered:{activity.id}")
