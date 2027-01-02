-- OUR SEARCH: Public engagement totals without exposing private saves.

create table if not exists public.creator_ai_shares (
    id uuid primary key default gen_random_uuid(),
    ai_id uuid not null references public.ai_submissions(id) on delete cascade,
    user_id uuid not null references auth.users(id) on delete cascade,
    created_at timestamptz not null default now()
);

create index if not exists creator_ai_shares_ai_idx
    on public.creator_ai_shares(ai_id);

alter table public.creator_ai_shares enable row level security;

-- Only the secure RPC functions can access share records.
revoke all on public.creator_ai_shares from anon, authenticated;

create or replace function public.get_creator_ai_engagement_counts(
    p_ai_id uuid
)
returns table (
    likes bigint,
    comments bigint,
    shares bigint,
    saves bigint
)
language sql
security definer
set search_path = ''
as $$
    select
        (select count(*) from public.creator_ai_likes
         where ai_id = p_ai_id),
        (select count(*) from public.creator_ai_comments
         where ai_id = p_ai_id),
        (select count(*) from public.creator_ai_shares
         where ai_id = p_ai_id),
        (select count(*) from public.creator_ai_saves
         where ai_id = p_ai_id);
$$;

create or replace function public.record_creator_ai_share(
    p_ai_id uuid
)
returns void
language plpgsql
security definer
set search_path = ''
as $$
begin
    if (select auth.uid()) is null then
        raise exception 'Authentication required';
    end if;

    insert into public.creator_ai_shares (ai_id, user_id)
    values (p_ai_id, (select auth.uid()));
end;
$$;

revoke all on function public.get_creator_ai_engagement_counts(uuid)
    from public;
revoke all on function public.record_creator_ai_share(uuid)
    from public;

grant execute on function public.get_creator_ai_engagement_counts(uuid)
    to anon, authenticated;
grant execute on function public.record_creator_ai_share(uuid)
    to authenticated;
