-- OUR SEARCH: Social engagement for published creator AIs

create table if not exists public.creator_ai_likes (
    ai_id uuid not null references public.ai_submissions(id) on delete cascade,
    user_id uuid not null references auth.users(id) on delete cascade,
    created_at timestamptz not null default now(),
    primary key (ai_id, user_id)
);

create table if not exists public.creator_ai_comments (
    id uuid primary key default gen_random_uuid(),
    ai_id uuid not null references public.ai_submissions(id) on delete cascade,
    user_id uuid not null references auth.users(id) on delete cascade,
    body text not null check (char_length(trim(body)) between 1 and 2000),
    created_at timestamptz not null default now()
);

create table if not exists public.creator_ai_saves (
    ai_id uuid not null references public.ai_submissions(id) on delete cascade,
    user_id uuid not null references auth.users(id) on delete cascade,
    created_at timestamptz not null default now(),
    primary key (ai_id, user_id)
);

create index if not exists creator_ai_comments_ai_created_idx
    on public.creator_ai_comments (ai_id, created_at desc);

alter table public.creator_ai_likes enable row level security;
alter table public.creator_ai_comments enable row level security;
alter table public.creator_ai_saves enable row level security;

drop policy if exists "Anyone can view creator AI likes"
    on public.creator_ai_likes;
create policy "Anyone can view creator AI likes"
    on public.creator_ai_likes for select
    to anon, authenticated
    using (true);

drop policy if exists "Users can like creator AIs"
    on public.creator_ai_likes;
create policy "Users can like creator AIs"
    on public.creator_ai_likes for insert
    to authenticated
    with check (user_id = (select auth.uid()));

drop policy if exists "Users can remove their creator AI likes"
    on public.creator_ai_likes;
create policy "Users can remove their creator AI likes"
    on public.creator_ai_likes for delete
    to authenticated
    using (user_id = (select auth.uid()));

drop policy if exists "Anyone can view creator AI comments"
    on public.creator_ai_comments;
create policy "Anyone can view creator AI comments"
    on public.creator_ai_comments for select
    to anon, authenticated
    using (true);

drop policy if exists "Users can comment on creator AIs"
    on public.creator_ai_comments;
create policy "Users can comment on creator AIs"
    on public.creator_ai_comments for insert
    to authenticated
    with check (
        user_id = (select auth.uid())
        and char_length(trim(body)) between 1 and 2000
    );

drop policy if exists "Users can delete their own creator AI comments"
    on public.creator_ai_comments;
create policy "Users can delete their own creator AI comments"
    on public.creator_ai_comments for delete
    to authenticated
    using (user_id = (select auth.uid()));

drop policy if exists "Users can view their own creator AI saves"
    on public.creator_ai_saves;
create policy "Users can view their own creator AI saves"
    on public.creator_ai_saves for select
    to authenticated
    using (user_id = (select auth.uid()));

drop policy if exists "Users can save creator AIs"
    on public.creator_ai_saves;
create policy "Users can save creator AIs"
    on public.creator_ai_saves for insert
    to authenticated
    with check (user_id = (select auth.uid()));

drop policy if exists "Users can remove their creator AI saves"
    on public.creator_ai_saves;
create policy "Users can remove their creator AI saves"
    on public.creator_ai_saves for delete
    to authenticated
    using (user_id = (select auth.uid()));

grant select on public.creator_ai_likes to anon, authenticated;
grant select, insert, delete on public.creator_ai_comments to anon, authenticated;
grant select, insert, delete on public.creator_ai_saves to authenticated;
grant insert, delete on public.creator_ai_likes to authenticated;
