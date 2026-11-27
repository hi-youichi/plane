# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

from django.urls import path

from plane.api.views.notification import AgentNotificationStreamEndpoint


urlpatterns = [
    path(
        "workspaces/<str:slug>/notifications/stream/",
        AgentNotificationStreamEndpoint.as_view(),
        name="agent-notification-stream",
    ),
]
