DO
$$
BEGIN
   IF NOT EXISTS (
      SELECT FROM pg_database WHERE datname = 'airflowdb'
   ) THEN
      EXECUTE 'CREATE DATABASE airflowdb';
   END IF;
END
$$;
