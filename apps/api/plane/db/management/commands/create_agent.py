# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

import json
from uuid import UUID, uuid4

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from plane.db.models import (
    APIToken,
    BotTypeEnum,
    ProjectMember,
    User,
    UserNotificationPreference,
    Workspace,
    WorkspaceMember,
)
from plane.utils.permissions import ROLE


class Command(BaseCommand):
    help = "Create a workspace agent, grant it project membership, and print its API key."

    def add_arguments(self, parser):
        parser.add_argument("workspace")
        parser.add_argument("name")
        parser.add_argument("--project", required=True, action="append", type=UUID)

    @transaction.atomic
    def handle(self, *args, **options):
        name = options["name"].strip()
        if not name or len(name) > 255:
            raise CommandError("The agent name must contain between 1 and 255 characters.")

        workspace = Workspace.objects.filter(slug=options["workspace"]).first()
        if workspace is None:
            raise CommandError("Workspace not found.")

        project_ids = set(options["project"])
        projects = list(workspace.workspace_project.filter(pk__in=project_ids, archived_at__isnull=True))
        if len(projects) != len(project_ids):
            raise CommandError("Every project must be active and belong to the workspace.")

        username = f"agent_{uuid4().hex}"
        agent = User(
            username=username,
            email=f"{username}@agents.invalid",
            display_name=name,
            first_name=name,
            is_bot=True,
            bot_type=BotTypeEnum.AGENT,
        )
        agent.set_unusable_password()
        agent.save()
        WorkspaceMember.objects.create(workspace=workspace, member=agent, role=ROLE.GUEST.value)
        for project in projects:
            ProjectMember.objects.create(project=project, member=agent, role=ROLE.MEMBER.value)
        UserNotificationPreference.objects.create(
            user=agent,
            property_change=False,
            state_change=False,
            comment=False,
            mention=False,
            issue_completed=False,
        )
        token = APIToken.objects.create(label="Agent", user=agent, user_type=1, workspace=workspace)
        return json.dumps({"agent_id": str(agent.id), "api_key": token.token})
