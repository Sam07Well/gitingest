import pytest
from unittest.mock import MagicMock, patch, AsyncMock
from server.query_processor import process_query
from server.models import PatternType, IngestSuccessResponse

@pytest.mark.asyncio
async def test_process_query_multiple_urls():
    with patch("server.query_processor.parse_remote_repo", new_callable=AsyncMock) as mock_parse, \
         patch("server.query_processor.process_patterns") as mock_patterns, \
         patch("server.query_processor.clone_repo", new_callable=AsyncMock) as mock_clone, \
         patch("server.query_processor.ingest_query") as mock_ingest, \
         patch("server.query_processor.validate_github_token"), \
         patch("server.query_processor._check_s3_cache", new_callable=AsyncMock, return_value=None), \
         patch("server.query_processor._cleanup_repository"), \
         patch("server.query_processor._store_digest_content"), \
         patch("server.query_processor._generate_digest_url", return_value="http://digest"), \
         patch("server.query_processor.fetch_repo_description", new_callable=AsyncMock, return_value="Description"):

        # Setup mocks
        mock_query = MagicMock()
        mock_query.user_name = "user"
        mock_query.repo_name = "repo"
        mock_query.slug = "user-repo"
        mock_query.commit = "sha"
        mock_query.id = "uuid"
        mock_query.extract_clone_config.return_value = MagicMock()

        # Make parse_remote_repo return the mock query
        mock_parse.return_value = mock_query

        mock_patterns.return_value = (set(), set())

        mock_ingest.return_value = ("Summary", "Tree", "Content")

        input_text = "https://github.com/user/repo1\nhttps://github.com/user/repo2"

        response = await process_query(
            input_text=input_text,
            max_file_size=10,
            pattern_type=PatternType.EXCLUDE,
            pattern=""
        )

        assert isinstance(response, IngestSuccessResponse)
        # Check that we have multiple sections in content
        assert response.content.count("--- user/repo ---") == 2
        assert mock_parse.call_count == 2

        # Check meta analysis flow (description fetch)
        response_meta = await process_query(
            input_text="https://github.com/user/repo1",
            max_file_size=10,
            pattern_type=PatternType.EXCLUDE,
            pattern="",
            analysis_type="meta"
        )
        assert isinstance(response_meta, IngestSuccessResponse)
        assert "Description: Description" in response_meta.summary
