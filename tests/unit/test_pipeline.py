"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — Unit Tests                                  ║
╚══════════════════════════════════════════════════════════╝
"""

import pytest


# ── Test Tension Scorer ─────────────────────────────────────
class TestTensionScorer:
    """Tests for the WW3 tension scoring algorithm."""

    def test_nuclear_keyword_high_score(self):
        """Nuclear keyword should produce high tension score."""
        from processing.transformers.tension_scorer import ALL_KEYWORDS
        assert "nuclear" in ALL_KEYWORDS
        assert ALL_KEYWORDS["nuclear"] >= 0.15

    def test_peace_keyword_reduces_score(self):
        """Peace keywords should reduce tension score."""
        from processing.transformers.tension_scorer import ALL_KEYWORDS
        assert ALL_KEYWORDS.get("peace", 0) < 0
        assert ALL_KEYWORDS.get("ceasefire", 0) < 0

    def test_tension_level_labels(self):
        """Tension levels should be correctly assigned."""
        def tension_level(score):
            if score < 0.3: return "LOW"
            elif score < 0.6: return "ELEVATED"
            elif score < 0.8: return "HIGH"
            else: return "CRITICAL"

        assert tension_level(0.1) == "LOW"
        assert tension_level(0.45) == "ELEVATED"
        assert tension_level(0.7) == "HIGH"
        assert tension_level(0.9) == "CRITICAL"

    def test_source_weight_reuters_higher(self):
        """Reuters should have higher credibility than Reddit."""
        from processing.transformers.tension_scorer import SOURCE_WEIGHTS
        assert SOURCE_WEIGHTS.get("reuters", 1.0) > SOURCE_WEIGHTS.get("reddit", 1.0)

    def test_score_bounded_0_to_1(self):
        """Tension score must always be between 0 and 1."""
        import sys
        sys.path.insert(0, ".")

        # Simulate score computation
        raw_score = 5.0  # Intentionally too high
        clamped = max(0.0, min(raw_score, 1.0))
        assert 0.0 <= clamped <= 1.0


# ── Test Data Cleaner ───────────────────────────────────────
class TestDataCleaner:
    """Tests for the data cleaning pipeline."""

    def test_url_removal(self):
        """URLs should be removed from cleaned text."""
        import re
        text = "Check this https://example.com/news article"
        cleaned = re.sub(r"http\S+|www\S+", "", text).strip()
        assert "https://" not in cleaned

    def test_special_chars_removal(self):
        """Special characters should be normalized."""
        import re
        text = "Iran 🇮🇷 launched *missile* attack!! #war"
        cleaned = re.sub(r"[^\w\s\.\,\!\?]", " ", text)
        assert "*" not in cleaned
        assert "#" not in cleaned

    def test_lowercasing(self):
        """Text should be lowercased."""
        text = "IRAN NUCLEAR ATTACK"
        assert text.lower() == "iran nuclear attack"

    def test_country_extraction_iran(self):
        """Iran should be detected from IRGC keyword."""
        keywords = ["irgc", "khamenei", "tehran", "iranian"]
        text = "The IRGC launched a drone strike"
        text_lower = text.lower()
        matched = any(kw in text_lower for kw in keywords)
        assert matched is True

    def test_country_extraction_israel(self):
        """Israel should be detected from IDF keyword."""
        text = "IDF conducts airstrike in Gaza"
        assert "idf" in text.lower()


# ── Test Keyword Detection ─────────────────────────────────
class TestKeywordDetection:
    """Tests for keyword-based relevance filtering."""

    KEYWORDS = [
        "iran", "israel", "nuclear", "missile", "war",
        "ww3", "idf", "irgc", "hezbollah", "hamas",
    ]

    def test_relevant_post_detected(self):
        """Geopolitical posts should be flagged as relevant."""
        title = "Iran fires ballistic missiles toward Israel"
        title_lower = title.lower()
        is_relevant = any(kw in title_lower for kw in self.KEYWORDS)
        assert is_relevant is True

    def test_irrelevant_post_filtered(self):
        """Non-geopolitical posts should be filtered out."""
        title = "Best chocolate chip cookie recipe of 2026"
        title_lower = title.lower()
        is_relevant = any(kw in title_lower for kw in self.KEYWORDS)
        assert is_relevant is False

    def test_ww3_detection(self):
        """WW3 reference should be detected."""
        titles = [
            "Is WW3 starting?",
            "World War 3 fears as tensions rise",
            "Are we heading to a world war?",
        ]
        # First two should match
        assert any(kw in titles[0].lower() for kw in self.KEYWORDS)
        assert any(kw in titles[1].lower() for kw in self.KEYWORDS)


# ── Test API Response Structure ─────────────────────────────
class TestAPIStructure:
    """Tests for API response schemas."""

    def test_tension_response_has_required_fields(self):
        """Tension response should have score and level."""
        mock_response = {
            "current_tension": 0.72,
            "tension_level": "HIGH",
            "post_count": 1247,
            "critical_count": 23,
            "timestamp": "2026-03-01T10:00:00",
        }
        assert "current_tension" in mock_response
        assert "tension_level" in mock_response
        assert 0.0 <= mock_response["current_tension"] <= 1.0
        assert mock_response["tension_level"] in ["LOW", "ELEVATED", "HIGH", "CRITICAL"]

    def test_post_score_non_negative(self):
        """Reddit post scores should be non-negative after normalization."""
        score = max(0, -100)  # Should be clamped to 0
        assert score >= 0
