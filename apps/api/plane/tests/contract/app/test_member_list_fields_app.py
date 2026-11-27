# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

"""Guests must only see ``id``/``member``/``role`` from the member endpoints (WEB-10019 / SEC-122).

The views pass ``fields=("id", "member", "role")`` to ``WorkSpaceMemberSerializer``
(``fields = "__all__"``); ``DynamicBaseSerializer`` used to ignore it.
"""

import pytest
from rest_framework.test import APIClient

from plane.db.models import BotTypeEnum, Issue, IssueAssignee, Project, ProjectMember, State, WorkspaceMember
from plane.tests.factories import UserFactory

ALLOWED = {"id", "member", "role"}
NON_GUEST_WORKSPACE_FIELDS = ALLOWED | {"is_active", "created_at"}
PROJECT_LIST_FIELDS = ALLOWED | {"original_role", "created_at"}


@pytest.fixture
def guest_client(workspace, create_user):
    guest = UserFactory(username="guest-user")
    WorkspaceMember.objects.create(workspace=workspace, member=guest, role=5, is_active=True)
    project = Project.objects.create(name="P", identifier="PRJ", workspace=workspace, created_by=create_user)
    ProjectMember.objects.create(workspace=workspace, project=project, member=guest, role=5, is_active=True)
    client = APIClient()
    client.force_authenticate(user=guest)
    client.project = project
    return client


@pytest.mark.contract
@pytest.mark.django_db
class TestGuestMemberFields:
    def test_workspace_member_list(self, guest_client, workspace):
        response = guest_client.get(f"/api/workspaces/{workspace.slug}/members/")

        assert response.status_code == 200
        assert response.data
        for row in response.data:
            assert set(row) == ALLOWED

    def test_workspace_member_retrieve(self, guest_client, workspace):
        member = WorkspaceMember.objects.filter(workspace=workspace, role=20).first()

        response = guest_client.get(f"/api/workspaces/{workspace.slug}/members/{member.id}/")

        assert response.status_code == 200
        assert set(response.data) == ALLOWED

    def test_project_member_list(self, guest_client, workspace):
        response = guest_client.get(f"/api/workspaces/{workspace.slug}/projects/{guest_client.project.id}/members/")

        assert response.status_code == 200
        assert response.data
        for row in response.data:
            assert set(row) == PROJECT_LIST_FIELDS


@pytest.mark.contract
@pytest.mark.django_db
class TestNonGuestMemberFields:
    """The web app reads these keys; the allowlists must not drop them for members/admins."""

    def test_workspace_member_list_keeps_is_active_and_created_at(self, session_client, workspace):
        response = session_client.get(f"/api/workspaces/{workspace.slug}/members/")

        assert response.status_code == 200
        assert response.data
        for row in response.data:
            assert set(row) == NON_GUEST_WORKSPACE_FIELDS

    def test_workspace_member_retrieve_keeps_is_active_and_created_at(self, session_client, workspace):
        member = WorkspaceMember.objects.filter(workspace=workspace, role=20).first()

        response = session_client.get(f"/api/workspaces/{workspace.slug}/members/{member.id}/")

        assert response.status_code == 200
        assert set(response.data) == NON_GUEST_WORKSPACE_FIELDS

    def test_project_member_list_keeps_original_role_and_created_at(self, session_client, workspace, create_user):
        project = Project.objects.create(name="P2", identifier="PR2", workspace=workspace, created_by=create_user)
        ProjectMember.objects.create(workspace=workspace, project=project, member=create_user, role=20, is_active=True)

        response = session_client.get(f"/api/workspaces/{workspace.slug}/projects/{project.id}/members/")

        assert response.status_code == 200
        assert response.data
        for row in response.data:
            assert set(row) == PROJECT_LIST_FIELDS

    def test_assign_agent_using_the_project_roster(self, session_client, workspace, create_user, settings, mock_celery):
        settings.WEB_URL = "http://testserver"
        project = Project.objects.create(name="Support", identifier="SUP", workspace=workspace)
        ProjectMember.objects.create(project=project, member=create_user, role=20)

        agent = UserFactory(is_bot=True, bot_type=BotTypeEnum.AGENT, is_active=True)
        seed_bot = UserFactory(is_bot=True, bot_type=BotTypeEnum.WORKSPACE_SEED, is_active=True)
        disabled_agent = UserFactory(is_bot=True, bot_type=BotTypeEnum.AGENT, is_active=False)
        for bot in (agent, seed_bot, disabled_agent):
            WorkspaceMember.objects.create(workspace=workspace, member=bot, role=5)
            ProjectMember.objects.create(project=project, member=bot, role=15)

        project_url = f"/api/workspaces/{workspace.slug}/projects/{project.id}/"
        roster = session_client.get(project_url + "members/")
        assert roster.status_code == 200
        assert {str(row["member"]) for row in roster.data} == {str(create_user.id), str(agent.id)}
        workspace_roster = session_client.get(f"/api/workspaces/{workspace.slug}/members/")
        assert any(str(row["member"]["id"]) == str(agent.id) for row in workspace_roster.data)

        state = State.objects.create(project=project, name="Backlog", group="backlog", default=True)
        issue = Issue.objects.create(project=project, state=state, name="Needs triage")
        response = session_client.patch(
            project_url + f"issues/{issue.id}/", {"assignee_ids": [str(agent.id)]}, format="json"
        )
        assert response.status_code == 204
        assert IssueAssignee.objects.filter(issue=issue, assignee=agent).exists()
