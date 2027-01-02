-- OUR SEARCH: Individual message delivery and read receipts

alter table public.messages
add column if not exists delivered_at timestamptz,
add column if not exists read_at timestamptz;

create index if not exists messages_receipt_lookup_idx
on public.messages (conversation_id, sender_id, created_at);

drop policy if exists "Recipients can update incoming message receipts"
on public.messages;

create policy "Recipients can update incoming message receipts"
on public.messages
for update to authenticated
using (
    sender_id <> (select auth.uid())
    and exists (
        select 1
        from public.conversations c
        where c.id = messages.conversation_id
          and (
              c.participant_one = (select auth.uid())
              or c.participant_two = (select auth.uid())
          )
    )
)
with check (
    sender_id <> (select auth.uid())
    and exists (
        select 1
        from public.conversations c
        where c.id = messages.conversation_id
          and (
              c.participant_one = (select auth.uid())
              or c.participant_two = (select auth.uid())
          )
    )
);

grant update (delivered_at, read_at)
on public.messages to authenticated;
