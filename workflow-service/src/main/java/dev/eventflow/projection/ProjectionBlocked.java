package dev.eventflow.projection;

final class ProjectionBlocked extends RuntimeException {
    ProjectionBlocked(String message) {
        super(message);
    }
}
