# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

import uuid

from django.db import models


class PlaneEvent(models.Model):
    id = models.BigAutoField(primary_key=True)
    event_id = models.UUIDField(default=uuid.uuid4, unique=True, editable=False)
    operation_id = models.UUIDField()
    workspace_id = models.UUIDField()
    project_id = models.UUIDField()
    issue_id = models.UUIDField()
    comment_id = models.UUIDField(null=True)
    actor_id = models.UUIDField(null=True)
    event_type = models.CharField(max_length=64)
    source = models.CharField(max_length=32)
    occurred_at = models.DateTimeField(auto_now_add=True)
    targeted = models.BooleanField(default=False)
    data = models.JSONField(default=dict)

    class Meta:
        indexes = [
            models.Index(fields=["workspace_id", "id"], name="plane_event_workspace_pos"),
            models.Index(fields=["workspace_id", "project_id", "id"], name="plane_event_project_pos"),
        ]


class PlaneEventRecipient(models.Model):
    event = models.ForeignKey(PlaneEvent, on_delete=models.CASCADE, related_name="recipients")
    user_id = models.UUIDField()
    reasons = models.JSONField()

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user_id", "event"], name="plane_event_user_unique"),
        ]
