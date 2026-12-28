-- Replace the old five-argument RPC with the capability-aware version.

DROP FUNCTION IF EXISTS public.save_creator_ai_connection(
    text, uuid, text, text, text
);

CREATE FUNCTION public.save_creator_ai_connection(
    p_test_token_hash text,
    p_creator_id uuid,
    p_name text,
    p_description text,
    p_category text,
    p_personalization_enabled boolean,
    p_memory_enabled boolean,
    p_plugins_enabled boolean
)
RETURNS TABLE (
    saved_submission_id uuid,
    saved_connection_id uuid
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = ''
AS $$
DECLARE
    v_connection public.ai_creator_connections%ROWTYPE;
    v_submission_id uuid;
BEGIN
    IF p_test_token_hash IS NULL
       OR length(p_test_token_hash) <> 64
       OR p_creator_id IS NULL
       OR length(trim(p_name)) NOT BETWEEN 2 AND 80
       OR length(trim(p_description)) > 2000
       OR length(trim(p_category)) > 50
       OR p_personalization_enabled IS NULL
       OR p_memory_enabled IS NULL
       OR p_plugins_enabled IS NULL
    THEN
        RAISE EXCEPTION 'Invalid submission details';
    END IF;

    SELECT *
    INTO v_connection
    FROM public.ai_creator_connections
    WHERE test_token_hash = p_test_token_hash
      AND creator_id = p_creator_id
      AND status = 'staged'
      AND expires_at > now()
    FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Connection test expired or invalid';
    END IF;

    INSERT INTO public.ai_submissions (
        creator_id,
        name,
        description,
        category,
        submission_type,
        api_provider,
        status,
        personalization_enabled,
        memory_enabled,
        plugins_enabled
    )
    VALUES (
        p_creator_id,
        trim(p_name),
        trim(p_description),
        trim(p_category),
        'api_connection',
        v_connection.provider,
        'published',
        p_personalization_enabled,
        p_memory_enabled,
        p_plugins_enabled
    )
    RETURNING id INTO v_submission_id;

    UPDATE public.ai_creator_connections
    SET submission_id = v_submission_id,
        status = 'active',
        test_token_hash = NULL,
        expires_at = NULL,
        updated_at = now()
    WHERE id = v_connection.id;

    RETURN QUERY
    SELECT v_submission_id, v_connection.id;
END;
$$;

REVOKE ALL ON FUNCTION public.save_creator_ai_connection(
    text, uuid, text, text, text, boolean, boolean, boolean
) FROM PUBLIC, anon, authenticated;

GRANT EXECUTE ON FUNCTION public.save_creator_ai_connection(
    text, uuid, text, text, text, boolean, boolean, boolean
) TO service_role;
