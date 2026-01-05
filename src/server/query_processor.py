"""Process a query by parsing input, cloning a repository, and generating a summary."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import TYPE_CHECKING, cast

from gitingest.clone import clone_repo
from gitingest.ingestion import ingest_query
from gitingest.query_parser import parse_remote_repo
from gitingest.utils.git_utils import resolve_commit, validate_github_token, fetch_repo_description
from gitingest.utils.logging_config import get_logger
from gitingest.utils.pattern_utils import process_patterns
from server.models import IngestErrorResponse, IngestResponse, IngestSuccessResponse, PatternType, S3Metadata
from server.s3_utils import (
    _build_s3_url,
    check_s3_object_exists,
    generate_s3_file_path,
    get_metadata_from_s3,
    is_s3_enabled,
    upload_metadata_to_s3,
    upload_to_s3,
)
from server.server_config import MAX_DISPLAY_SIZE

# Initialize logger for this module
logger = get_logger(__name__)

if TYPE_CHECKING:
    from gitingest.schemas.cloning import CloneConfig
    from gitingest.schemas.ingestion import IngestionQuery


def _cleanup_repository(clone_config: CloneConfig) -> None:
    """Clean up the cloned repository after processing."""
    try:
        local_path = Path(clone_config.local_path)
        if local_path.exists():
            shutil.rmtree(local_path)
            logger.info("Successfully cleaned up repository", extra={"local_path": str(local_path)})
    except (PermissionError, OSError):
        logger.exception("Could not delete repository", extra={"local_path": str(clone_config.local_path)})


async def _check_s3_cache(
    query: IngestionQuery,
    input_text: str,
    max_file_size: int,
    pattern_type: str,
    pattern: str,
    token: str | None,
) -> IngestSuccessResponse | None:
    """Check if digest already exists on S3 and return response if found.

    Parameters
    ----------
    query : IngestionQuery
        The parsed query object.
    input_text : str
        Original input text.
    max_file_size : int
        Maximum file size in KB.
    pattern_type : str
        Pattern type (include/exclude).
    pattern : str
        Pattern string.
    token : str | None
        GitHub token.

    Returns
    -------
    IngestSuccessResponse | None
        Response if file exists on S3, None otherwise.

    """
    if not is_s3_enabled():
        return None

    try:
        # Use git ls-remote to get commit SHA without cloning
        clone_config = query.extract_clone_config()
        logger.info("Resolving commit for S3 cache check", extra={"repo_url": query.url})
        query.commit = await resolve_commit(clone_config, token=token)
        logger.info("Commit resolved successfully", extra={"repo_url": query.url, "commit": query.commit})

        # Generate S3 file path using the resolved commit
        s3_file_path = generate_s3_file_path(
            source=query.url,
            user_name=cast("str", query.user_name),
            repo_name=cast("str", query.repo_name),
            commit=query.commit,
            subpath=query.subpath,
            include_patterns=query.include_patterns,
            ignore_patterns=query.ignore_patterns,
        )

        # Check if file exists on S3
        if check_s3_object_exists(s3_file_path):
            # File exists on S3, serve it directly without cloning
            s3_url = _build_s3_url(s3_file_path)
            query.s3_url = s3_url

            short_repo_url = f"{query.user_name}/{query.repo_name}"

            # Try to get cached metadata
            metadata = get_metadata_from_s3(s3_file_path)

            if metadata:
                # Use cached metadata if available
                summary = metadata.summary
                tree = metadata.tree
                content = metadata.content
            else:
                # Fallback to placeholder messages if metadata not available
                summary = "Digest served from cache (S3). Download the full digest to see content details."
                tree = "Digest served from cache. Download the full digest to see the file tree."
                content = "Digest served from cache. Download the full digest to see the content."

            return IngestSuccessResponse(
                repo_url=input_text,
                short_repo_url=short_repo_url,
                summary=summary,
                digest_url=s3_url,
                tree=tree,
                content=content,
                default_max_file_size=max_file_size,
                pattern_type=pattern_type,
                pattern=pattern,
            )
    except Exception as exc:
        # Log the exception but don't fail the entire request
        logger.warning("S3 cache check failed, falling back to normal cloning", extra={"error": str(exc)})

    logger.info("Digest not found in S3 cache, proceeding with normal cloning", extra={"repo_url": query.url})
    return None


def _store_digest_content(
    query: IngestionQuery,
    clone_config: CloneConfig,
    digest_content: str,
    summary: str,
    tree: str,
    content: str,
) -> None:
    """Store digest content either to S3 or locally based on configuration.

    Parameters
    ----------
    query : IngestionQuery
        The query object containing repository information.
    clone_config : CloneConfig
        The clone configuration object.
    digest_content : str
        The complete digest content to store.
    summary : str
        The summary content for metadata.
    tree : str
        The tree content for metadata.
    content : str
        The file content for metadata.

    """
    if is_s3_enabled():
        # Upload to S3 instead of storing locally
        s3_file_path = generate_s3_file_path(
            source=query.url,
            user_name=cast("str", query.user_name),
            repo_name=cast("str", query.repo_name),
            commit=query.commit,
            subpath=query.subpath,
            include_patterns=query.include_patterns,
            ignore_patterns=query.ignore_patterns,
        )
        s3_url = upload_to_s3(content=digest_content, s3_file_path=s3_file_path, ingest_id=query.id)

        # Also upload metadata JSON for caching
        metadata = S3Metadata(
            summary=summary,
            tree=tree,
            content=content,
        )
        try:
            upload_metadata_to_s3(metadata=metadata, s3_file_path=s3_file_path, ingest_id=query.id)
            logger.info("Successfully uploaded metadata to S3")
        except Exception as metadata_exc:
            # Log the error but don't fail the entire request
            logger.warning("Failed to upload metadata to S3", extra={"error": str(metadata_exc)})

        # Store S3 URL in query for later use
        query.s3_url = s3_url
    else:
        # Store locally
        local_txt_file = Path(clone_config.local_path).with_suffix(".txt")
        with local_txt_file.open("w", encoding="utf-8") as f:
            f.write(digest_content)


def _generate_digest_url(query: IngestionQuery) -> str:
    """Generate the digest URL based on S3 configuration.

    Parameters
    ----------
    query : IngestionQuery
        The query object containing repository information.

    Returns
    -------
    str
        The digest URL.

    Raises
    ------
    RuntimeError
        If S3 is enabled but no S3 URL was generated.

    """
    if is_s3_enabled():
        digest_url = getattr(query, "s3_url", None)
        if not digest_url:
            # This should not happen if S3 upload was successful
            msg = "S3 is enabled but no S3 URL was generated"
            raise RuntimeError(msg)
        return digest_url
    return f"/api/download/file/{query.id}"


async def process_query(
    input_text: str,
    max_file_size: int,
    pattern_type: PatternType,
    pattern: str,
    token: str | None = None,
    analysis_type: str = "full",
) -> IngestResponse:
    """Process a query by parsing input, cloning a repository, and generating a summary.

    Handle user input, process Git repository data, and prepare
    a response for rendering a template with the processed results or an error message.

    Parameters
    ----------
    input_text : str
        Input text provided by the user, typically a Git repository URL or slug.
    max_file_size : int
        Max file size in KB to be include in the digest.
    pattern_type : PatternType
        Type of pattern to use (either "include" or "exclude")
    pattern : str
        Pattern to include or exclude in the query, depending on the pattern type.
    token : str | None
        GitHub personal access token (PAT) for accessing private repositories.
    analysis_type : str
        The type of analysis (full or meta).

    Returns
    -------
    IngestResponse
        A union type, corresponding to IngestErrorResponse or IngestSuccessResponse

    Raises
    ------
    RuntimeError
        If the commit hash is not found (should never happen).

    """
    if token:
        validate_github_token(token)

    urls = [line.strip() for line in input_text.splitlines() if line.strip()]
    if not urls:
        return IngestErrorResponse(error="No URLs provided")

    # Process multiple URLs
    # We will aggregate content, but for the response object we need one "main" result.
    # We'll use the first one as primary for metadata like repo_url.
    # Or we can create a composite result.

    full_summary = ""
    full_tree = ""
    full_content = ""
    first_query = None
    short_repo_url = ""

    for url_input in urls:
        try:
            query = await parse_remote_repo(url_input, token=token)
            query.analysis_type = analysis_type

            # For the first repo, keep the query for later reference
            if not first_query:
                first_query = query

            query.url = cast("str", query.url)
            query.max_file_size = max_file_size * 1024
            query.ignore_patterns, query.include_patterns = process_patterns(
                exclude_patterns=pattern if pattern_type == PatternType.EXCLUDE else None,
                include_patterns=pattern if pattern_type == PatternType.INCLUDE else None,
            )

            # Check if digest already exists on S3 before cloning (ONLY if single URL and full analysis)
            if len(urls) == 1 and analysis_type == "full":
                s3_response = await _check_s3_cache(
                    query=query,
                    input_text=input_text,
                    max_file_size=max_file_size,
                    pattern_type=pattern_type.value,
                    pattern=pattern,
                    token=token,
                )
                if s3_response:
                    return s3_response

            clone_config = query.extract_clone_config()
            await clone_repo(clone_config, token=token)

            # The commit hash should always be available at this point
            if not query.commit:
                msg = "Unexpected error: no commit hash found"
                raise RuntimeError(msg)

            # For meta analysis, fetch description
            description = ""
            if analysis_type == "meta":
                description = await fetch_repo_description(query.url, token=token)

            try:
                summary, tree, content = ingest_query(query)

                if analysis_type == "meta" and description:
                     # Insert description after "Repository: ..." line
                     lines = summary.splitlines()
                     if lines:
                         lines.insert(1, f"Description: {description}")
                         summary = "\n".join(lines) + "\n"

                # Aggregate results
                full_summary += f"--- {query.user_name}/{query.repo_name} ---\n{summary}\n"
                full_tree += f"--- {query.user_name}/{query.repo_name} ---\n{tree}\n"
                full_content += f"--- {query.user_name}/{query.repo_name} ---\n{content}\n"

                if not short_repo_url:
                    short_repo_url = f"{query.user_name}/{query.repo_name}"
                else:
                    short_repo_url += f", {query.user_name}/{query.repo_name}"

            except Exception as exc:
                _print_error(query.url, exc, max_file_size, pattern_type.value, pattern)
                # Clean up repository even if processing failed
                _cleanup_repository(clone_config)
                # Continue with other repos? Or fail?
                # User likely wants partial success or failure report.
                # We'll append error to content.
                full_content += f"--- {url_input} ---\nError processing: {exc}\n\n"

            # Clean up
            _cleanup_repository(clone_config)

        except Exception as exc:
             logger.warning("Failed to process repository", extra={"input_text": url_input, "error": str(exc)})
             full_content += f"--- {url_input} ---\nError parsing/cloning: {exc}\n\n"

    # Final response construction
    if not first_query:
         return IngestErrorResponse(error="No valid repositories processed")

    # If only one repo, we might want to behave as before (S3 upload etc).
    # If multiple, we might skip S3 or create a special object.
    # For now, we reuse the first query ID for generating download URL/file.

    digest_content = full_tree + "\n" + full_content

    # Store locally using first query ID (since we need an ID for the file)
    # We fake a clone_config for local path based on first query
    first_clone_config = first_query.extract_clone_config()
    # We need to use the ID based path
    local_txt_file = Path(first_clone_config.local_path).parent.parent / str(first_query.id) / f"{first_query.slug}.txt" # Wait, extract_clone_config uses local_path from query

    # Ingest query puts things in TMP_BASE_PATH / id / slug
    # We want to write to TMP_BASE_PATH / id / slug.txt?
    # _store_digest_content does: local_txt_file = Path(clone_config.local_path).with_suffix(".txt")

    # We need to manually write if we have multiple or modified content
    # Let's use _store_digest_content with the first query but the full content.
    _store_digest_content(first_query, first_clone_config, digest_content, full_summary, full_tree, full_content)

    if len(full_content) > MAX_DISPLAY_SIZE:
        full_content = (
            f"(Files content cropped to {int(MAX_DISPLAY_SIZE / 1_000)}k characters, "
            "download full ingest to see more)\n" + full_content[:MAX_DISPLAY_SIZE]
        )

    digest_url = _generate_digest_url(first_query)

    return IngestSuccessResponse(
        repo_url=input_text,
        short_repo_url=short_repo_url[:100] + "..." if len(short_repo_url) > 100 else short_repo_url,
        summary=full_summary,
        digest_url=digest_url,
        tree=full_tree,
        content=full_content,
        default_max_file_size=max_file_size,
        pattern_type=pattern_type,
        pattern=pattern,
        analysis_type=analysis_type,
    )


def _print_query(url: str, max_file_size: int, pattern_type: str, pattern: str) -> None:
    """Print a formatted summary of the query details for debugging.

    Parameters
    ----------
    url : str
        The URL associated with the query.
    max_file_size : int
        The maximum file size allowed for the query, in bytes.
    pattern_type : str
        Specifies the type of pattern to use, either "include" or "exclude".
    pattern : str
        The actual pattern string to include or exclude in the query.

    """
    default_max_file_kb = 50
    logger.info(
        "Processing query",
        extra={
            "url": url,
            "max_file_size_kb": int(max_file_size / 1024),
            "pattern_type": pattern_type,
            "pattern": pattern,
            "custom_size": int(max_file_size / 1024) != default_max_file_kb,
        },
    )


def _print_error(url: str, exc: Exception, max_file_size: int, pattern_type: str, pattern: str) -> None:
    """Print a formatted error message for debugging.

    Parameters
    ----------
    url : str
        The URL associated with the query that caused the error.
    exc : Exception
        The exception raised during the query or process.
    max_file_size : int
        The maximum file size allowed for the query, in bytes.
    pattern_type : str
        Specifies the type of pattern to use, either "include" or "exclude".
    pattern : str
        The actual pattern string to include or exclude in the query.

    """
    logger.error(
        "Query processing failed",
        extra={
            "url": url,
            "max_file_size_kb": int(max_file_size / 1024),
            "pattern_type": pattern_type,
            "pattern": pattern,
            "error": str(exc),
        },
    )


def _print_success(url: str, max_file_size: int, pattern_type: str, pattern: str, summary: str) -> None:
    """Print a formatted success message for debugging.

    Parameters
    ----------
    url : str
        The URL associated with the successful query.
    max_file_size : int
        The maximum file size allowed for the query, in bytes.
    pattern_type : str
        Specifies the type of pattern to use, either "include" or "exclude".
    pattern : str
        The actual pattern string to include or exclude in the query.
    summary : str
        A summary of the query result, including details like estimated tokens.

    """
    estimated_tokens = summary[summary.index("Estimated tokens:") + len("Estimated ") :]
    logger.info(
        "Query processing completed successfully",
        extra={
            "url": url,
            "max_file_size_kb": int(max_file_size / 1024),
            "pattern_type": pattern_type,
            "pattern": pattern,
            "estimated_tokens": estimated_tokens,
        },
    )
