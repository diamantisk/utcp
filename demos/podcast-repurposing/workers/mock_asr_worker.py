#!/usr/bin/env python3
"""
Mock ASR (Automatic Speech Recognition) Worker for UTCP
Simulates a transcription service like Whisper, AssemblyAI, etc.

This worker demonstrates:
- Streaming partial transcription results
- Progress tracking
- Timestamp generation
- UTCP worker lifecycle management
"""

import asyncio
import grpc
import json
import logging
import os
import signal
import sys
import time
import uuid
from typing import AsyncIterator

# Add proto path for imports
sys.path.append(os.path.join(os.path.dirname(__file__), '../../../proto'))

# Import generated protobuf stubs
# NOTE: You need to generate these first with:
# python -m grpc_tools.protoc -I../../proto --python_out=. --grpc_python_out=. ../../proto/utcp/v1/utcp.proto

try:
    from utcp.v1 import utcp_pb2, utcp_pb2_grpc
except ImportError:
    print("ERROR: Proto files not generated. Run:")
    print("  cd demos/podcast-repurposing/workers")
    print("  python -m grpc_tools.protoc -I../../../proto --python_out=. --grpc_python_out=. ../../../proto/utcp/v1/utcp.proto")
    sys.exit(1)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s'
)
logger = logging.getLogger(__name__)

# Mock transcript chunks (simulating real-time transcription)
MOCK_TRANSCRIPT_CHUNKS = [
    (0.0, 5.2, "Welcome to the Tech Innovators podcast."),
    (5.2, 9.8, "Today we're discussing the future of distributed systems."),
    (9.8, 14.5, "Joining us is Dr. Sarah Chen, a leading expert in microservices architecture."),
    (14.5, 19.2, "Dr. Chen, thank you for being here. Can you tell us about your recent work?"),
    (19.2, 25.8, "Thanks for having me. We've been exploring how modern protocols like gRPC enable seamless tool orchestration."),
    (25.8, 32.4, "One key challenge is managing distributed workflows with proper backpressure and cancellation."),
    (32.4, 38.9, "That's where frameworks like UTCP come in, providing production-grade primitives."),
    (38.9, 45.1, "We've seen teams reduce their integration complexity by 80% using tool-based architectures."),
    (45.1, 51.3, "The magic is in the separation of concerns: orchestration logic lives outside the invocation layer."),
    (51.3, 57.8, "This makes systems both simpler and more scalable. Fascinating insights, Dr. Chen!"),
]


class MockASRWorker:
    def __init__(self, gateway_addr: str, instance_id: str):
        self.gateway_addr = gateway_addr
        self.instance_id = instance_id
        self.running = True

    async def create_tool_info(self) -> utcp_pb2.ToolInfo:
        """Create ToolInfo for ASR transcription tool"""
        tool_info = utcp_pb2.ToolInfo(
            name="asr.transcribe.v1",
            version="1.0.0",
            description="Automatic Speech Recognition - Transcribe audio to text with timestamps",
            tags=["asr", "transcription", "audio", "demo"],
        )

        # Interface definition
        interface = utcp_pb2.ToolInterface(
            description="Transcribes audio files to text with word-level timestamps. "
                       "Supports streaming partial results for long-form content.",
        )

        # Input parameters
        interface.input_params.extend([
            utcp_pb2.Parameter(
                name="audio_url",
                description="URL of the audio file to transcribe (s3://, http://, https://)",
                type=utcp_pb2.Parameter.STRING,
                required=True,
                constraints=[
                    utcp_pb2.Constraint(
                        type=utcp_pb2.Constraint.PATTERN,
                        pattern=r"^(s3://|https?://)",
                    )
                ]
            ),
            utcp_pb2.Parameter(
                name="language",
                description="Language code (e.g., 'en', 'es', 'fr') or 'auto' for detection",
                type=utcp_pb2.Parameter.STRING,
                required=False,
                default_value="auto",
            ),
            utcp_pb2.Parameter(
                name="stream_partials",
                description="Stream partial transcription results as they become available",
                type=utcp_pb2.Parameter.BOOLEAN,
                required=False,
                default_value="true",
            ),
            utcp_pb2.Parameter(
                name="include_timestamps",
                description="Include word-level timestamps in the output",
                type=utcp_pb2.Parameter.BOOLEAN,
                required=False,
                default_value="true",
            ),
        ])

        # Output parameters
        interface.output_params.extend([
            utcp_pb2.Parameter(
                name="text",
                description="Full transcribed text",
                type=utcp_pb2.Parameter.STRING,
            ),
            utcp_pb2.Parameter(
                name="segments",
                description="List of transcript segments with timestamps [{'start': 0.0, 'end': 5.2, 'text': '...'}]",
                type=utcp_pb2.Parameter.STRING,  # JSON array
            ),
            utcp_pb2.Parameter(
                name="language_detected",
                description="Detected language code",
                type=utcp_pb2.Parameter.STRING,
            ),
            utcp_pb2.Parameter(
                name="duration_seconds",
                description="Total audio duration in seconds",
                type=utcp_pb2.Parameter.NUMBER,
            ),
            utcp_pb2.Parameter(
                name="confidence",
                description="Average transcription confidence score (0.0-1.0)",
                type=utcp_pb2.Parameter.NUMBER,
            ),
        ])

        # Usage examples
        interface.examples.extend([
            utcp_pb2.ToolExample(
                name="transcribe_podcast",
                description="Transcribe a podcast episode",
                input="""{
    "audio_url": "s3://podcasts-production/episode1.mp3",
    "language": "en",
    "stream_partials": true
}""",
                output="""{
    "text": "Welcome to the Tech Innovators podcast...",
    "segments": [...],
    "language_detected": "en",
    "duration_seconds": 3600.5,
    "confidence": 0.94
}""",
            )
        ])

        tool_info.interface.CopyFrom(interface)

        # Capabilities
        capabilities = utcp_pb2.ToolCapabilities(
            streaming=True,
            cancellable=True,
            max_concurrency=5,
            queue_capacity=10,
            timeout_seconds=3600,  # 1 hour for long podcasts
        )
        tool_info.capabilities.CopyFrom(capabilities)

        # Metadata
        metadata = utcp_pb2.ToolMetadataV2(
            categories=["audio", "audio.transcription", "ml.asr"],
            keywords=["speech", "voice", "transcription", "stt", "speech-to-text"],
            use_cases=[
                "Transcribe podcast episodes to text",
                "Convert audio interviews to written format",
                "Generate subtitles for video content",
                "Extract spoken content from recordings",
            ],
        )
        tool_info.metadata_v2.CopyFrom(metadata)

        return tool_info

    async def process_job(
        self,
        job_id: str,
        parameters: dict,
        tx_stream
    ):
        """Simulate ASR transcription with streaming partials"""
        try:
            audio_url = parameters.get("audio_url", "")
            language = parameters.get("language", "auto")
            stream_partials = parameters.get("stream_partials", True)
            include_timestamps = parameters.get("include_timestamps", True)

            logger.info(f"[Job {job_id}] Starting transcription: {audio_url}")

            # Send Started message
            await tx_stream.write(utcp_pb2.WorkerAction(
                started=utcp_pb2.StartedAction(
                    invocation_id=job_id,
                    message="Transcription started - processing audio...",
                )
            ))

            # Simulate progressive transcription with partials
            full_text = []
            segments = []

            total_chunks = len(MOCK_TRANSCRIPT_CHUNKS)
            for i, (start_time, end_time, text) in enumerate(MOCK_TRANSCRIPT_CHUNKS):
                # Simulate processing time
                await asyncio.sleep(0.5)

                full_text.append(text)
                segments.append({
                    "start": start_time,
                    "end": end_time,
                    "text": text,
                })

                progress = (i + 1) / total_chunks

                if stream_partials:
                    # Send partial result
                    partial_payload = {
                        "tokens": text,
                        "timestamp_start": start_time,
                        "timestamp_end": end_time,
                        "segment_index": i,
                    }

                    await tx_stream.write(utcp_pb2.WorkerAction(
                        partial=utcp_pb2.PartialAction(
                            invocation_id=job_id,
                            payload=json.dumps(partial_payload),
                            progress=progress,
                        )
                    ))

                    logger.info(f"[Job {job_id}] Partial {i+1}/{total_chunks}: {text[:50]}...")

            # Final output
            output_data = {
                "text": " ".join(full_text),
                "language_detected": "en",
                "duration_seconds": MOCK_TRANSCRIPT_CHUNKS[-1][1],
                "confidence": 0.94,
            }

            if include_timestamps:
                output_data["segments"] = json.dumps(segments)

            await tx_stream.write(utcp_pb2.WorkerAction(
                output=utcp_pb2.OutputAction(
                    invocation_id=job_id,
                    data=json.dumps(output_data),
                )
            ))

            logger.info(f"[Job {job_id}] Transcription completed successfully")

        except Exception as e:
            logger.error(f"[Job {job_id}] Transcription failed: {e}")
            await tx_stream.write(utcp_pb2.WorkerAction(
                failure=utcp_pb2.FailureAction(
                    invocation_id=job_id,
                    error_type=utcp_pb2.FailureAction.INTERNAL_ERROR,
                    message=f"Transcription failed: {str(e)}",
                )
            ))

    async def run(self):
        """Main worker loop"""
        logger.info(f"Starting Mock ASR Worker (instance: {self.instance_id})")
        logger.info(f"Connecting to gateway at {self.gateway_addr}")

        retry_delay = 0.5
        max_retry_delay = 32.0

        while self.running:
            try:
                async with grpc.aio.insecure_channel(self.gateway_addr) as channel:
                    stub = utcp_pb2_grpc.ToolRuntimeV1Stub(channel)

                    # Create bidirectional stream
                    async def request_generator():
                        # Send WorkerHello
                        tool_info = await self.create_tool_info()
                        hello = utcp_pb2.WorkerHello(
                            instance_id=self.instance_id,
                            tool=tool_info,
                        )

                        yield utcp_pb2.WorkerAction(hello=hello)
                        logger.info("Sent WorkerHello, waiting for assignments...")

                        # Keep connection alive and send heartbeats
                        while self.running:
                            await asyncio.sleep(20)
                            yield utcp_pb2.WorkerAction(
                                heartbeat=utcp_pb2.HeartbeatAction()
                            )

                    # Process assignments from gateway
                    response_stream = stub.Work(request_generator())

                    async for message in response_stream:
                        if message.HasField("assign"):
                            assign = message.assign
                            job_id = assign.invocation_id

                            logger.info(f"Received assignment: {job_id}")

                            # Parse parameters
                            params = json.loads(assign.start.parameters) if assign.start.parameters else {}

                            # Process job asynchronously
                            asyncio.create_task(
                                self.process_job(job_id, params, response_stream)
                            )

                        elif message.HasField("cancel"):
                            cancel = message.cancel
                            logger.info(f"Received cancel for job: {cancel.invocation_id}")
                            # In real implementation, would cancel running job

                        elif message.HasField("upload"):
                            upload = message.upload
                            logger.info(f"Received upload chunk: {len(upload.data)} bytes")
                            # In real implementation, would handle binary upload

                    logger.warning("Stream closed by gateway")

            except grpc.aio.AioRpcError as e:
                logger.error(f"gRPC error: {e.code()} - {e.details()}")
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, max_retry_delay)

            except Exception as e:
                logger.error(f"Unexpected error: {e}", exc_info=True)
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, max_retry_delay)

            if self.running:
                logger.info(f"Reconnecting in {retry_delay}s...")

        logger.info("Worker stopped")


async def main():
    gateway_addr = os.getenv("UTCP_ADDR", "localhost:50051")
    instance_id = os.getenv("UTCP_INSTANCE_ID", str(uuid.uuid4()))

    worker = MockASRWorker(gateway_addr, instance_id)

    # Handle graceful shutdown
    def signal_handler(signum, frame):
        logger.info(f"Received signal {signum}, shutting down...")
        worker.running = False

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
