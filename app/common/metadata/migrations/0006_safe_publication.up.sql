ALTER TABLE batch_manifest
    ADD COLUMN curated_manifest_uri text,
    ADD COLUMN curated_manifest_checksum_sha256 text,
    ADD COLUMN published_record_count bigint,
    ADD COLUMN published_at timestamptz,
    ADD CONSTRAINT curated_manifest_checksum_format CHECK (
        curated_manifest_checksum_sha256 IS NULL
        OR curated_manifest_checksum_sha256 ~ '^[0-9a-f]{64}$'
    ),
    ADD CONSTRAINT published_record_count_nonnegative CHECK (
        published_record_count IS NULL OR published_record_count >= 0
    ),
    ADD CONSTRAINT curated_publication_complete CHECK (
        (curated_manifest_uri IS NULL
            AND curated_manifest_checksum_sha256 IS NULL
            AND published_record_count IS NULL
            AND published_at IS NULL)
        OR
        (curated_manifest_uri IS NOT NULL
            AND btrim(curated_manifest_uri) <> ''
            AND curated_manifest_checksum_sha256 IS NOT NULL
            AND published_record_count IS NOT NULL
            AND published_at IS NOT NULL)
    ),
    ADD CONSTRAINT curated_manifest_uri_unique UNIQUE (curated_manifest_uri);
