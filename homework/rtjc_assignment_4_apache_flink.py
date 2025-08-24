import os
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment
from pyflink.table.expressions import col, lit, call
from pyflink.table.window import Session, Tumble


def create_kafka_source_table(t_env):
    """
    Reads JSON events from Kafka and parses event_time → event_ts (TIMESTAMP(3)).
    Adds a 15s watermark for late events.
    """
    kafka_key = os.environ.get("KAFKA_WEB_TRAFFIC_KEY", "")
    kafka_secret = os.environ.get("KAFKA_WEB_TRAFFIC_SECRET", "")
    pattern = "yyyy-MM-dd''T''HH:mm:ss.SSS''Z''"

    ddl = f"""
    CREATE TABLE processed_events_kafka (
        ip        VARCHAR,
        event_time VARCHAR,
        referrer  VARCHAR,
        host      VARCHAR,
        url       VARCHAR,
        geodata   VARCHAR,
        event_ts AS TO_TIMESTAMP(event_time, '{pattern}'),
        WATERMARK FOR event_ts AS event_ts - INTERVAL '15' SECOND
    ) WITH (
        'connector' = 'kafka',
        'properties.bootstrap.servers' = '{os.environ.get("KAFKA_URL")}',
        'topic' = '{os.environ.get("KAFKA_TOPIC")}',
        'properties.group.id' = '{os.environ.get("KAFKA_GROUP")}',
        'properties.security.protocol' = 'SASL_SSL',
        'properties.sasl.mechanism' = 'PLAIN',
        'properties.sasl.jaas.config' = 'org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_key}" password="{kafka_secret}";',
        'scan.startup.mode' = 'latest-offset',
        'properties.auto.offset.reset' = 'latest',
        'format' = 'json'
    )
    """
    t_env.execute_sql(ddl)
    return "processed_events_kafka"


def create_web_sessions_sink(t_env):
    """
    JDBC sink where each row is one session for (ip, host).
    """
    ddl = f"""
    CREATE TABLE web_sessions (
        session_start TIMESTAMP(3),
        session_end   TIMESTAMP(3),
        ip            VARCHAR,
        host          VARCHAR,
        event_count   BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{os.environ.get("POSTGRES_URL")}',
        'table-name' = 'web_sessions',
        'username' = '{os.environ.get("POSTGRES_USER", "postgres")}',
        'password' = '{os.environ.get("POSTGRES_PASSWORD", "postgres")}',
        'driver'   = 'org.postgresql.Driver'
    )
    """
    t_env.execute_sql(ddl)
    return "web_sessions"


def create_session_stats_by_host_sink(t_env):
    """
    Optional hourly host summary: how many sessions and events per host per hour.
    Makes "averages" queries fast and simple.
    """
    ddl = f"""
    CREATE TABLE session_stats_by_host (
        window_hour TIMESTAMP(3),
        host        VARCHAR,
        sessions    BIGINT,
        events      BIGINT
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{os.environ.get("POSTGRES_URL")}',
        'table-name' = 'session_stats_by_host',
        'username' = '{os.environ.get("POSTGRES_USER", "postgres")}',
        'password' = '{os.environ.get("POSTGRES_PASSWORD", "postgres")}',
        'driver'   = 'org.postgresql.Driver'
    )
    """
    t_env.execute_sql(ddl)
    return "session_stats_by_host"


def run():
    # streaming env
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000)   # 10s is sane for a demo
    env.set_parallelism(3)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    # source + sinks
    src  = create_kafka_source_table(t_env)
    sess = create_web_sessions_sink(t_env)
    stats = create_session_stats_by_host_sink(t_env)

    # ------------- SESSIONIZATION -------------
    # Rule: session window on event_ts with a 5 minute gap, keyed by ip + host
    sessions = (
        t_env.from_path(src)
            .window(
                Session
                  .with_gap(lit(5).minutes)       # inactivity gap = 5 min
                  .on(col("event_ts"))
                  .alias("w")
            )
            .group_by(col("w"), col("ip"), col("host"))
            .select(
                col("w").start.alias("session_start"),
                col("w").end.alias("session_end"),
                col("ip"),
                col("host"),
                col("event_ts").count.alias("event_count")
            )
    )

    # write sessions to Postgres
    sessions.execute_insert(sess)

    

if __name__ == "__main__":
    run()


# Create temporary view for analytics
    t_env.create_temporary_view("sessions_view", sessions)

    # Write individual sessions to PostgreSQL
    sessions.execute_insert(sess)

    # ------------- HOST ANALYTICS FOR ASSIGNMENT QUESTIONS -------------
    # Calculate analytics per host to answer the assignment questions
    host_stats = (
        sessions
        .group_by(col("host"))
        .select(
            col("host"),
            col("ip").count.alias("total_sessions"),
            col("event_count").sum.alias("total_events"),
            col("event_count").avg.alias("avg_events_per_session"),
            call('CURRENT_TIMESTAMP').alias("processed_at")
        )
    )

    # Write host analytics
    host_stats.execute_insert(analytics)

    # ------------- SPECIFIC ASSIGNMENT ANALYTICS -------------
    # Create a filtered view for just the hosts mentioned in the assignment
    assignment_hosts_sql = """
    SELECT 
        host,
        COUNT(*) as total_sessions,
        SUM(event_count) as total_events,
        AVG(CAST(event_count AS DOUBLE)) as avg_events_per_session,
        CURRENT_TIMESTAMP as processed_at
    FROM sessions_view
    WHERE host IN ('zachwilson.techcreator.io', 'zachwilson.tech', 'lulu.techcreator.io')
       OR host LIKE '%.techcreator.io'
    GROUP BY host
    """
    


#  # Average events per session for TechCreator hosts:

# SELECT AVG(event_count)::numeric(10,2)
# FROM web_sessions
# WHERE host LIKE '%.techcreator.io';


# # Compare hosts:

# SELECT host,
#        AVG(event_count)::numeric(10,2) AS avg_events_per_session,
#        COUNT(*) AS sessions,
#        SUM(event_count) AS total_events
# FROM web_sessions
# GROUP BY host
# ORDER BY avg_events_per_session DESC;