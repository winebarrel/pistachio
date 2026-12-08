CREATE TABLE public.items (
    id serial,
    v integer
);
ALTER TABLE public.items ALTER COLUMN id DROP NOT NULL;
