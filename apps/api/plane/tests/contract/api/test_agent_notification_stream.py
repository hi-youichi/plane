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
from django.db import transaction
from rest_framework.test import APIClient

from plane.bgtasks.agent_notification_task import agent_notification_stream_key, publish_comment_mentions
from plane.bgtasks.issue_activities_task import issue_activity
from plane.db.models import (
    APIToken,
    BotTypeEnum,
    Issue,
    IssueActivity,
    IssueAssignee,
    IssueComment,
    PlaneEvent,
    Project,
    ProjectMember,
    State,
    User,
    WorkspaceMember,
)
from plane.events.workitems import record_workitem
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


def agent_client(key):
    client = APIClient()
    client.credentials(HTTP_X_API_KEY=key)
    return client


@async_to_sync
async def read_frames(response, count):
    chunks = response.streaming_content
    frames = []
    try:
        for _ in range(count):
            chunk = (await asyncio.wait_for(anext(chunks), timeout=3)).decode()
            cursor, name, data = chunk.splitlines()[:3]
            frames.append(
                (cursor.removeprefix("id: "), name.removeprefix("event: "), json.loads(data.removeprefix("data: ")))
            )
    finally:
        await chunks.aclose()
    return frames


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
    def test_related_reassignment_and_scope_expansion(
        self, workspace, project, agent_factory, session_client, settings
    ):
        settings.WEB_URL = "http://testserver"
        first, first_key = agent_factory("First")
        second, second_key = agent_factory("Second")
        first_client, second_client = agent_client(first_key), agent_client(second_key)
        stream_url = f"/api/v1/workspaces/{workspace.slug}/notifications/stream/?protocol=2"
        work_items = f"/api/workspaces/{workspace.slug}/projects/{project.pk}/issues/"
        with (
            patch.object(issue_activity, "delay"),
            patch("plane.app.views.issue.base.model_activity.delay"),
        ):
            old_unrelated = session_client.post(work_items, {"name": "Before widening"}, format="json")
            assert old_unrelated.status_code == 201, old_unrelated.data
            created = session_client.post(
                work_items, {"name": "Assigned", "assignee_ids": [str(first.pk)]}, format="json"
            )
            assert created.status_code == 201, created.data
            issue_id = created.data["id"]
            first_cursor, kind, data = read_frames(first_client.get(stream_url), 1)[0]
            assert kind == "stream.ready" and data["level"] == "related"
            second_cursor = read_frames(second_client.get(stream_url), 1)[0][0]
            url = f"{work_items}{issue_id}/"
            assignment_id = IssueAssignee.objects.get(issue_id=issue_id, assignee=first).pk
            unchanged = session_client.patch(url, {"assignee_ids": [str(first.pk)]}, format="json")
            assert unchanged.status_code == 204, unchanged.data
            assert IssueAssignee.objects.get(issue_id=issue_id, assignee=first).pk == assignment_id
            assert PlaneEvent.objects.filter(issue_id=issue_id).count() == 2
            changed = session_client.patch(url, {"assignee_ids": [str(second.pk)], "priority": "urgent"}, format="json")
            assert changed.status_code == 204, changed.data
            widened = f"{stream_url}&level=project&project_ids={project.pk}"
            response = first_client.get(widened, HTTP_LAST_EVENT_ID=first_cursor)
            first_after, first_kind, first_data = read_frames(response, 2)[1]
            assert first_kind == "workitem.updated"
            assert first_data["changes"]["assignee_ids"] == {"from": [str(first.pk)], "to": [str(second.pk)]}
            assert first_data["changes"]["priority"]["to"] == "urgent"
            assert first_data["related_by"] == ["assignee"]
            assert len(PlaneEvent.objects.filter(issue_id=issue_id, event_type="workitem.updated")) == 1

            _, second_update, assignment = read_frames(
                second_client.get(stream_url, HTTP_LAST_EVENT_ID=second_cursor), 3
            )
            assert second_update[1] == "workitem.updated"
            assert assignment[1] == "assignment"
            assert assignment[2]["operation_id"] == first_data["operation_id"]
            assert assignment[2]["assignment_id"] == str(
                IssueAssignee.objects.get(issue_id=issue_id, assignee=second).pk
            )

            fresh = session_client.post(work_items, {"name": "After widening"}, format="json")
            assert fresh.status_code == 201, fresh.data
            _, kind, payload = read_frames(first_client.get(widened, HTTP_LAST_EVENT_ID=first_after), 2)[1]
            assert kind == "workitem.created"
            assert payload["issue_id"] == str(fresh.data["id"])

    def test_project_and_workspace_authorization_on_replay(self, workspace, project, agent_factory, create_user):
        agent, key = agent_factory("Notifications")
        client = agent_client(key)
        url = f"/api/v1/workspaces/{workspace.slug}/notifications/stream/?protocol=2"
        assert client.get(f"{url}&level=workspace").status_code == 403
        assert client.get(f"{url}&level=project&project_ids={uuid4()}").status_code == 403
        WorkspaceMember.objects.filter(workspace=workspace, member=agent).update(role=20)
        cursor = read_frames(client.get(f"{url}&level=workspace"), 1)[0][0]
        issue = Issue.objects.create(project=project, name="Restricted")
        with transaction.atomic():
            record_workitem(issue, actor_id=create_user.pk, source="web")
        ProjectMember.objects.filter(project=project, member=agent).update(is_active=False)
        response = client.get(f"{url}&level=workspace", HTTP_LAST_EVENT_ID=cursor)
        assert read_frames(response, 2)[1][1:] == ("stream.checkpoint", {})
        other, other_key = agent_factory("Other")
        WorkspaceMember.objects.filter(workspace=workspace, member=other).update(role=20)
        assert agent_client(other_key).get(f"{url}&level=workspace", HTTP_LAST_EVENT_ID=cursor).status_code == 400

    def test_api_create_and_comment_share_operation_without_duplicate_recipients(
        self, workspace, project, agent_factory, settings
    ):
        settings.WEB_URL = "http://testserver"
        agent, key = agent_factory("Author")
        client = agent_client(key)
        url = f"/api/v1/workspaces/{workspace.slug}/notifications/stream/?protocol=2"
        work_items = f"/api/v1/workspaces/{workspace.slug}/projects/{project.pk}/work-items/"
        cursor = read_frames(client.get(url), 1)[0][0]
        with patch.object(issue_activity, "delay"), patch("plane.api.views.issue.model_activity.delay"):
            created = client.post(work_items, {"name": "Self-assigned", "assignees": [str(agent.pk)]}, format="json")
            assert created.status_code == 201, created.data
            posted = client.post(
                f"{work_items}{created.data['id']}/comments/", {"comment_html": mention(agent)}, format="json"
            )
            assert posted.status_code == 201, posted.data
        _, new, assignment, comment, mention_event = read_frames(client.get(url, HTTP_LAST_EVENT_ID=cursor), 5)
        assert new[1] == "workitem.created"
        assert new[2]["related_by"] == ["actor", "assignee", "creator"]
        assert assignment[1] == "assignment"
        assert new[2]["operation_id"] == assignment[2]["operation_id"]
        assert comment[1] == "workitem.comment.created"
        assert set(comment[2]["related_by"]) >= {"actor", "author", "assignee", "mentioned"}
        assert mention_event[1] == "mention"
        assert comment[2]["operation_id"] == mention_event[2]["operation_id"]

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


@pytest.mark.contract
@pytest.mark.django_db(transaction=True)
def test_asgi_streams_committed_workitems_related_by_creator(workspace, project, agent_factory):
    agent, api_key = agent_factory("Creator")

    def create_issue():
        with transaction.atomic():
            issue = Issue(project=project, name="Created by agent and unassigned")
            issue.save(created_by_id=agent.pk)
            record_workitem(issue, source="api")
        return issue.pk

    @async_to_sync
    async def check_stream():
        connection = ApplicationCommunicator(
            get_asgi_application(),
            {
                "type": "http",
                "method": "GET",
                "scheme": "http",
                "path": f"/api/v1/workspaces/{workspace.slug}/notifications/stream/",
                "query_string": b"protocol=2",
                "headers": [(b"host", b"testserver"), (b"x-api-key", api_key.encode())],
            },
        )
        try:
            await connection.send_input({"type": "http.request"})
            assert (await connection.receive_output(timeout=5))["status"] == 200
            ready = await connection.receive_output(timeout=5)
            assert b"event: stream.ready\n" in ready["body"]
            issue_id = await sync_to_async(create_issue)()
            event = await connection.receive_output(timeout=5)
            assert b"event: workitem.created\n" in event["body"]
            assert str(issue_id).encode() in event["body"]
            assert b'"related_by":["creator"]' in event["body"]
        finally:
            await connection.send_input({"type": "http.disconnect"})
            await connection.wait()

    check_stream()
