package anordine.scheduled.job.webflux;

public enum RunPolicy {
    /** Default: serialize runs; if a run is still executing, next ticks queue. */
    SERIALIZED,
    /** At-most-once per window: if a run is already executing, drop incoming ticks. */
    AT_MOST_ONCE_DROP_WHILE_RUNNING
}
