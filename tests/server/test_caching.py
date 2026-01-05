import pytest
from unittest.mock import MagicMock, patch, AsyncMock
from server.query_processor import process_query
from server.models import PatternType, IngestSuccessResponse

@pytest.mark.asyncio
async def test_caching_restored():
    with patch("server.query_processor.parse_remote_repo", new_callable=AsyncMock) as mock_parse, \
         patch("server.query_processor.process_patterns") as mock_patterns, \
         patch("server.query_processor.clone_repo", new_callable=AsyncMock) as mock_clone, \
         patch("server.query_processor.ingest_query") as mock_ingest, \
         patch("server.query_processor.validate_github_token"), \
         patch("server.query_processor._check_s3_cache", new_callable=AsyncMock) as mock_check_s3, \
         patch("server.query_processor._cleanup_repository"), \
         patch("server.query_processor._store_digest_content"), \
         patch("server.query_processor._generate_digest_url", return_value="http://digest"):

        # Setup mocks
        mock_query = MagicMock()
        mock_query.user_name = "user"
        mock_query.repo_name = "repo"
        mock_query.slug = "user-repo"
        mock_query.commit = "sha"
        mock_query.id = "uuid"
        mock_query.extract_clone_config.return_value = MagicMock()
        mock_parse.return_value = mock_query
        mock_patterns.return_value = (set(), set())
        mock_ingest.return_value = ("Summary", "Tree", "Content")

        # Test 1: Single URL, Full Analysis -> Should check S3
        mock_check_s3.return_value = IngestSuccessResponse(
            repo_url="url", short_repo_url="short", summary="s", digest_url="d", tree="t", content="c",
            default_max_file_size=10, pattern_type="exclude", pattern="", analysis_type="full"
        )

        await process_query(
            input_text="https://github.com/user/repo",
            max_file_size=10,
            pattern_type=PatternType.EXCLUDE,
            pattern="",
            analysis_type="full"
        )

        mock_check_s3.assert_called_once()
        mock_clone.assert_not_called() # Should return cached response

        # Test 2: Multiple URLs -> Should NOT check S3
        mock_check_s3.reset_mock()
        mock_clone.reset_mock()

        await process_query(
            input_text="https://github.com/user/repo1\nhttps://github.com/user/repo2",
            max_file_size=10,
            pattern_type=PatternType.EXCLUDE,
            pattern="",
            analysis_type="full"
        )

        mock_check_s3.assert_not_called()
        assert mock_clone.call_count == 2

        # Test 3: Single URL, Meta Analysis -> Should NOT check S3 (because we need live stats/metadata)
        mock_check_s3.reset_mock()
        mock_clone.reset_mock()

        await process_query(
            input_text="https://github.com/user/repo",
            max_file_size=10,
            pattern_type=PatternType.EXCLUDE,
            pattern="",
            analysis_type="meta"
        )

        mock_check_s3.assert_not_called()
        mock_clone.assert_called_once()
