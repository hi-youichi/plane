# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

import pytest

from plane.api.views.notification import stream_notifications


@pytest.mark.unit
def test_stream_sends_heartbeat_and_closes_when_access_is_revoked():
    user = SimpleNamespace(id=uuid4())
    workspace_id = uuid4()
    redis = AsyncMock()
    redis.__aenter__.return_value = redis
    redis.xread.return_value = []
    tokens = Mock(aexists=AsyncMock(side_effect=[True, False]))

    async def check_stream():
        chunks = stream_notifications("key", workspace_id, user, "1-0")
        assert await anext(chunks) == ": connected\n\n"
        assert await anext(chunks) == ": heartbeat\n\n"
        with pytest.raises(StopAsyncIteration):
            await anext(chunks)

    with (
        patch("plane.api.views.notification.redis_instance", return_value=redis),
        patch("plane.api.views.notification.stream_tokens", return_value=tokens),
    ):
        asyncio.run(check_stream())

    assert tokens.aexists.await_count == 2
    redis.__aexit__.assert_awaited_once()
