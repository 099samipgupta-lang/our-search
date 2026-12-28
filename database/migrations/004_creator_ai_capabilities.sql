-- OUR SEARCH: Per-AI Creator SDK capabilities

ALTER TABLE public.ai_submissions
ADD COLUMN IF NOT EXISTS personalization_enabled boolean NOT NULL DEFAULT false,
ADD COLUMN IF NOT EXISTS memory_enabled boolean NOT NULL DEFAULT false,
ADD COLUMN IF NOT EXISTS plugins_enabled boolean NOT NULL DEFAULT false;

COMMENT ON COLUMN public.ai_submissions.personalization_enabled IS
'Whether this creator AI can use OUR SEARCH personalization infrastructure.';

COMMENT ON COLUMN public.ai_submissions.memory_enabled IS
'Whether this creator AI can use OUR SEARCH memory infrastructure.';

COMMENT ON COLUMN public.ai_submissions.plugins_enabled IS
'Whether this creator AI can use authorized OUR SEARCH integrations.';
