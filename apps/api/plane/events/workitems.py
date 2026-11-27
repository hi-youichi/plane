# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

from collections import defaultdict
from dataclasses import dataclass
from uuid import UUID, uuid4

from django.db import transaction

from plane.bgtasks.notification_task import extract_comment_mentions
from plane.db.models import (
    BotTypeEnum,
    Issue,
    IssueAssignee,
    IssueComment,
    IssueLabel,
    IssueSubscriber,
    PlaneEvent,
    PlaneEventRecipient,
    StateGroup,
    User,
    Workspace,
)


WORK_ITEM_FIELDS = (
    "name",
    "description_html",
    "description_json",
    "description_binary",
    "state_id",
    "priority",
    "start_date",
    "target_date",
    "parent_id",
    "type_id",
    "estimate_point_id",
    "point",
    "sort_order",
    "archived_at",
)
COMMENT_FIELDS = ("comment_html", "comment_json", "access", "attachments", "parent_id")
EVENT_TYPES = {
    "assignment",
    "mention",
    "workitem.created",
    "workitem.updated",
    "workitem.archived",
    "workitem.deleted",
    "workitem.restored",
    "workitem.comment.created",
    "workitem.comment.updated",
    "workitem.comment.deleted",
}


@dataclass
class WorkItemSnapshot:
    fields: dict
    assignees: dict
    related: dict


def get_actor(serializer, fallback=None):
    request = serializer.context.get("request")
    user = getattr(request, "user", None)
    return user.pk if user and user.is_authenticated else fallback


def related_users(issue, assignees):
    related = defaultdict(set)
    if issue.created_by_id:
        related[issue.created_by_id].add("creator")
    for user_id in assignees:
        related[user_id].add("assignee")
    for user_id in IssueSubscriber.objects.filter(issue_id=issue.pk).values_list("subscriber_id", flat=True):
        related[user_id].add("subscriber")
    return related


def snapshot_work_item(issue):
    assignees = dict(IssueAssignee.objects.filter(issue_id=issue.pk).values_list("assignee_id", "id"))
    fields = {field: getattr(issue, field) for field in WORK_ITEM_FIELDS}
    fields["assignee_ids"] = sorted(str(user_id) for user_id in assignees)
    fields["label_ids"] = sorted(
        str(label_id) for label_id in IssueLabel.objects.filter(issue_id=issue.pk).values_list("label_id", flat=True)
    )
    return WorkItemSnapshot(fields, assignees, related_users(issue, assignees))


def sync_assignees(issue, assignees):
    assignments = IssueAssignee.objects.filter(issue_id=issue.pk)
    current = {str(user_id) for user_id in assignments.values_list("assignee_id", flat=True)}
    requested = {str(getattr(assignee, "pk", assignee)) for assignee in assignees}
    removed = current - requested
    if removed:
        assignments.filter(assignee_id__in=removed).delete()
    IssueAssignee.objects.bulk_create(
        [
            IssueAssignee(
                issue=issue,
                assignee_id=user_id,
                workspace_id=issue.workspace_id,
                project_id=issue.project_id,
                created_by_id=issue.created_by_id,
                updated_by_id=issue.updated_by_id,
            )
            for user_id in requested - current
        ],
        ignore_conflicts=True,
    )


def lock_event_order(workspace_id):
    # Writers for a workspace assign positions in commit order. A sequence alone can expose
    # a later position before an earlier transaction commits.
    Workspace.objects.select_for_update(no_key=True).values_list("pk", flat=True).get(pk=workspace_id)


def create_event(
    issue, event_type, actor_id, source, operation_id, related, *, data=None, comment_id=None, targeted=False
):
    event = PlaneEvent.objects.create(
        workspace_id=issue.workspace_id,
        project_id=issue.project_id,
        issue_id=issue.pk,
        comment_id=comment_id,
        actor_id=actor_id,
        operation_id=operation_id,
        event_type=event_type,
        source=source,
        targeted=targeted,
        data=data or {},
    )
    PlaneEventRecipient.objects.bulk_create(
        [PlaneEventRecipient(event=event, user_id=user, reasons=sorted(reasons)) for user, reasons in related.items()]
    )


def record_workitem(issue, before=None, *, actor_id=None, source, event_type=None, operation_id=None):
    if issue.is_draft or (issue.state_id and issue.state.group == StateGroup.TRIAGE.value):
        return
    after = snapshot_work_item(issue)
    changes = {}
    if before is not None:
        for key, current in after.fields.items():
            previous = before.fields[key]
            if current != previous:
                if key.startswith("description") or key == "name":
                    changes["description" if key.startswith("description") else key] = {}
                else:
                    changes[key] = {"from": event_value(previous), "to": event_value(current)}
        if not changes and event_type is None:
            return
    if event_type is None:
        event_type = "workitem.created" if before is None else "workitem.updated"
        if "archived_at" in changes:
            event_type = "workitem.archived" if issue.archived_at else "workitem.restored"

    related = after.related
    if before is not None:
        for user, reasons in before.related.items():
            related[user].update(reasons)
    if actor_id:
        related[actor_id].add("actor")

    operation_id = operation_id or uuid4()
    lock_event_order(issue.workspace_id)
    payload = {"changes": changes}
    if event_type == "workitem.created":
        payload.update({"state_id": event_value(issue.state_id), "assignee_ids": after.fields["assignee_ids"]})
    create_event(issue, event_type, actor_id, source, operation_id, related, data=payload)

    if event_type == "workitem.deleted":
        return
    added = after.assignees.keys() - (before.assignees.keys() if before else set())
    agents = User.objects.filter(pk__in=added, is_active=True, is_bot=True, bot_type=BotTypeEnum.AGENT)
    for agent_id in agents.values_list("pk", flat=True):
        create_event(
            issue,
            "assignment",
            actor_id,
            source,
            operation_id,
            {agent_id: {"assignee"}},
            data={"assignment_id": str(after.assignees[agent_id])},
            targeted=True,
        )


def event_value(value):
    if value is None or isinstance(value, (int, float, str, bool, list)):
        return value
    return str(value)


def mention_ids(html):
    ids = set()
    for value in extract_comment_mentions(html):
        try:
            ids.add(UUID(value))
        except (ValueError, AttributeError):
            continue
    return ids


def record_comment(comment, before=None, *, actor_id, source, deleted=False):
    issue = Issue.objects.get(pk=comment.issue_id)
    if issue.is_draft or (issue.state_id and issue.state.group == StateGroup.TRIAGE.value):
        return
    if (
        before is not None
        and not deleted
        and all(getattr(before, field) == getattr(comment, field) for field in COMMENT_FIELDS)
    ):
        return
    old_mentions = mention_ids(before.comment_html) if before is not None else set()
    mentions = mention_ids(comment.comment_html)
    related = related_users(
        issue, IssueAssignee.objects.filter(issue_id=issue.pk).values_list("assignee_id", flat=True)
    )
    if actor_id:
        related[actor_id].add("actor")
    if comment.actor_id:
        related[comment.actor_id].add("author")
    for user_id in mentions | old_mentions:
        related[user_id].add("mentioned")

    operation_id = uuid4()
    action = "deleted" if deleted else "created" if before is None else "updated"
    lock_event_order(issue.workspace_id)
    create_event(issue, f"workitem.comment.{action}", actor_id, source, operation_id, related, comment_id=comment.pk)
    if deleted:
        return
    agents = User.objects.filter(
        pk__in=mentions - old_mentions, is_active=True, is_bot=True, bot_type=BotTypeEnum.AGENT
    )
    for agent_id in agents.values_list("pk", flat=True):
        create_event(
            issue,
            "mention",
            actor_id,
            source,
            operation_id,
            {agent_id: {"mentioned"}},
            comment_id=comment.pk,
            targeted=True,
        )


@transaction.atomic
def delete_workitem(issue, *, actor_id, source):
    issue = Issue.objects.select_for_update().get(pk=issue.pk)
    record_workitem(issue, actor_id=actor_id, source=source, event_type="workitem.deleted")
    issue.delete()


@transaction.atomic
def set_workitem_archive(issue, archived_at, *, actor_id, source):
    current = Issue.objects.select_for_update().get(pk=issue.pk)
    before = snapshot_work_item(current)
    current.archived_at = archived_at
    current.save()
    record_workitem(current, before, actor_id=actor_id, source=source)
    issue.archived_at = current.archived_at


@transaction.atomic
def bulk_update_workitems(proposed, fields, *, actor_id, source):
    proposed_values = {issue.pk: issue for issue in proposed}
    current = list(Issue.objects.select_for_update().filter(pk__in=proposed_values).order_by("pk"))
    before = {issue.pk: snapshot_work_item(issue) for issue in current}
    for issue in current:
        for field in fields:
            setattr(issue, field, getattr(proposed_values[issue.pk], field))
    Issue.objects.bulk_update(current, fields, batch_size=100)

    operation_id = uuid4()
    for issue in current:
        record_workitem(issue, before[issue.pk], actor_id=actor_id, source=source, operation_id=operation_id)


@transaction.atomic
def delete_comment(comment, *, actor_id, source):
    comment = IssueComment.objects.select_for_update().get(pk=comment.pk)
    record_comment(comment, actor_id=actor_id, source=source, deleted=True)
    comment.delete()


class RecordCommentEventsMixin:
    @transaction.atomic
    def create(self, validated_data):
        comment = super().create(validated_data)
        record_comment(comment, actor_id=get_actor(self, comment.actor_id), source=self.event_source)
        return comment

    @transaction.atomic
    def update(self, instance, validated_data):
        instance = IssueComment.objects.select_for_update().get(pk=instance.pk)
        before = IssueComment.objects.get(pk=instance.pk)
        comment = super().update(instance, validated_data)
        record_comment(comment, before, actor_id=get_actor(self, comment.updated_by_id), source=self.event_source)
        return comment
