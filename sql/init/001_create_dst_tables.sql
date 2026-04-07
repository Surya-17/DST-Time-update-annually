CREATE TABLE IF NOT EXISTS public.dst_start (
    id INTEGER PRIMARY KEY,
    transition_utc TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.dst_end (
    id INTEGER PRIMARY KEY,
    transition_utc TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO public.dst_start (id, transition_utc)
VALUES (1, NULL)
ON CONFLICT (id) DO NOTHING;

INSERT INTO public.dst_end (id, transition_utc)
VALUES (1, NULL)
ON CONFLICT (id) DO NOTHING;
