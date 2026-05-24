package com.example.shortvideo.recommendation;

public record ScoredVideo(String videoId, double score, String source) {
    public ScoredVideo withScore(double newScore, String newSource) {
        return new ScoredVideo(videoId, newScore, newSource);
    }
}
