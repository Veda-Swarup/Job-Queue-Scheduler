CREATE TABLE IF NOT EXISTS job_completion_counts (
    shard INT PRIMARY KEY,
    total BIGINT NOT NULL
);

-- Spread writes across shards so concurrent workers do not share one row lock.
CREATE OR REPLACE FUNCTION count_job_completion() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO job_completion_counts (shard, total)
    VALUES (NEW.id % 64, 1)
    ON CONFLICT (shard) DO UPDATE
    SET total = job_completion_counts.total + 1;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER job_completion_counter
AFTER UPDATE OF status ON jobs
FOR EACH ROW
WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.status = 'done')
EXECUTE FUNCTION count_job_completion();
