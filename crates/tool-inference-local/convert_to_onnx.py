#!/usr/bin/env python3
"""
Convert Hugging Face models to ONNX format for UTCP inference.

Usage:
    python convert_to_onnx.py <model_name> [output_dir]

Example:
    python convert_to_onnx.py distilbert-base-uncased-finetuned-sst-2-english ./models
"""

import argparse
import os
import sys
from pathlib import Path

try:
    from transformers import AutoTokenizer, AutoModelForSequenceClassification, AutoModelForTokenClassification
    from transformers.onnx import export, FeaturesManager
    import torch
except ImportError:
    print("Error: Required packages not installed.")
    print("Install with: pip install transformers torch onnx")
    sys.exit(1)


def convert_model_to_onnx(model_name: str, output_dir: str, task: str = "auto"):
    """
    Convert a Hugging Face model to ONNX format.

    Args:
        model_name: Hugging Face model identifier (e.g., "distilbert-base-uncased")
        output_dir: Output directory for ONNX model and tokenizer
        task: Task type (auto, sequence-classification, token-classification)
    """
    print(f"Converting {model_name} to ONNX...")

    # Create output directory
    output_path = Path(output_dir) / model_name.replace("/", "_")
    output_path.mkdir(parents=True, exist_ok=True)

    print(f"Output directory: {output_path}")

    # Auto-detect task if not specified
    if task == "auto":
        if "ner" in model_name.lower() or "token" in model_name.lower():
            task = "token-classification"
        else:
            task = "sequence-classification"

    print(f"Task: {task}")

    # Load tokenizer
    print("Loading tokenizer...")
    tokenizer = AutoTokenizer.from_pretrained(model_name)
    tokenizer.save_pretrained(output_path)
    print(f"  ✓ Tokenizer saved to {output_path}")

    # Load model based on task
    print("Loading model...")
    if task == "token-classification":
        model = AutoModelForTokenClassification.from_pretrained(model_name)
    else:
        model = AutoModelForSequenceClassification.from_pretrained(model_name)

    model.eval()
    print(f"  ✓ Model loaded")

    # Export to ONNX
    print("Exporting to ONNX...")
    onnx_path = output_path / "model.onnx"

    # Create dummy input
    dummy_input = tokenizer("This is a test", return_tensors="pt")

    # Export
    torch.onnx.export(
        model,
        (dummy_input["input_ids"], dummy_input["attention_mask"]),
        onnx_path,
        input_names=["input_ids", "attention_mask"],
        output_names=["logits"],
        dynamic_axes={
            "input_ids": {0: "batch", 1: "sequence"},
            "attention_mask": {0: "batch", 1: "sequence"},
            "logits": {0: "batch"},
        },
        opset_version=14,
        do_constant_folding=True,
    )

    print(f"  ✓ ONNX model saved to {onnx_path}")

    # Verify ONNX model
    print("Verifying ONNX model...")
    try:
        import onnx
        onnx_model = onnx.load(onnx_path)
        onnx.checker.check_model(onnx_model)
        print("  ✓ ONNX model is valid")
    except ImportError:
        print("  ⚠ onnx package not installed, skipping verification")
    except Exception as e:
        print(f"  ✗ ONNX model validation failed: {e}")
        return False

    # Test inference
    print("Testing inference...")
    try:
        import onnxruntime as ort
        session = ort.InferenceSession(str(onnx_path))

        test_input = tokenizer("This is a test", return_tensors="np", padding=True)
        outputs = session.run(
            None,
            {
                "input_ids": test_input["input_ids"],
                "attention_mask": test_input["attention_mask"],
            },
        )
        print(f"  ✓ Inference successful, output shape: {outputs[0].shape}")
    except ImportError:
        print("  ⚠ onnxruntime not installed, skipping inference test")
    except Exception as e:
        print(f"  ✗ Inference test failed: {e}")
        return False

    # Print configuration snippet
    print("\n" + "="*60)
    print("Add this to your models.json configuration:")
    print("="*60)

    model_config = f"""
{{
  "name": "inference.{task.replace('-', '.')}.{model_name.split('/')[-1]}.v1",
  "path": "./{output_path}/model.onnx",
  "tokenizer_path": "./{output_path}/tokenizer.json",
  "type": "{task.replace('-', '')}",
  "labels": {get_labels(model, task)},
  "max_tokens": 512,
  "max_concurrency": 10,
  "avg_latency_ms": 10,
  "cost_per_call": 0.0,
  "tags": ["{task.split('-')[0]}", "fast"],
  "description": "{model_name} model for {task}"
}}
"""
    print(model_config)
    print("="*60)

    return True


def get_labels(model, task):
    """Extract label names from model config."""
    try:
        if hasattr(model.config, 'id2label'):
            labels = [model.config.id2label[i] for i in sorted(model.config.id2label.keys())]
            return str(labels)
        else:
            return '["label_0", "label_1"]'
    except:
        return '["label_0", "label_1"]'


def main():
    parser = argparse.ArgumentParser(
        description="Convert Hugging Face models to ONNX for UTCP inference"
    )
    parser.add_argument(
        "model_name",
        help="Hugging Face model name (e.g., distilbert-base-uncased-finetuned-sst-2-english)",
    )
    parser.add_argument(
        "output_dir",
        nargs="?",
        default="./models",
        help="Output directory (default: ./models)",
    )
    parser.add_argument(
        "--task",
        default="auto",
        choices=["auto", "sequence-classification", "token-classification"],
        help="Task type (default: auto-detect)",
    )

    args = parser.parse_args()

    success = convert_model_to_onnx(args.model_name, args.output_dir, args.task)

    if success:
        print("\n✓ Conversion completed successfully!")
        print(f"\nNext steps:")
        print(f"1. Add the configuration above to models.json")
        print(f"2. Start the inference worker: cargo run -p tool-inference-local")
        print(f"3. Test with: grpcurl -plaintext -d '{{...}}' localhost:50051 utcp.v1.UtcpServiceV1/Invoke")
    else:
        print("\n✗ Conversion failed")
        sys.exit(1)


# Pre-configured popular models
POPULAR_MODELS = {
    "sentiment": [
        "distilbert-base-uncased-finetuned-sst-2-english",
        "cardiffnlp/twitter-roberta-base-sentiment",
        "nlptown/bert-base-multilingual-uncased-sentiment",
    ],
    "ner": [
        "dslim/bert-base-NER",
        "Jean-Baptiste/camembert-ner",
        "dbmdz/bert-large-cased-finetuned-conll03-english",
    ],
    "classification": [
        "facebook/bart-large-mnli",
        "typeform/distilbert-base-uncased-mnli",
    ],
}


if __name__ == "__main__":
    if len(sys.argv) == 1:
        print("UTCP Model Converter - Convert Hugging Face models to ONNX")
        print("="*60)
        print("\nUsage: python convert_to_onnx.py <model_name> [output_dir]")
        print("\nPopular models:")
        for category, models in POPULAR_MODELS.items():
            print(f"\n{category.upper()}:")
            for model in models:
                print(f"  - {model}")
        print("\nExample:")
        print("  python convert_to_onnx.py distilbert-base-uncased-finetuned-sst-2-english")
        sys.exit(0)

    main()
