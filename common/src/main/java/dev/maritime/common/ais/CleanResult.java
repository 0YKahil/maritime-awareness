package dev.maritime.common.ais;

/** Output of the AIS cleaner: a clean record or a quarantined one. */
public sealed interface CleanResult permits Position, StaticInfo, Quarantined {}
