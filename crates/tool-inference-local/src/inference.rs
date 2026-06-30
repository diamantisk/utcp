use crate::model_loader::{LoadedModel, ModelError, ModelType, Result};
use ndarray::{Array1, Array2, Axis};
use ort::{inputs, Value as OrtValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{debug, instrument};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InferenceRequest {
    pub text: String,
    pub max_length: Option<usize>,
    pub truncation: Option<bool>,
    pub return_tokens: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InferenceResult {
    /// Predicted label (for classification)
    pub label: Option<String>,

    /// Predicted label index
    pub label_id: Option<usize>,

    /// Confidence score
    pub score: Option<f32>,

    /// All class probabilities (for classification)
    pub scores: Option<Vec<f32>>,

    /// Token-level predictions (for NER)
    pub tokens: Option<Vec<TokenPrediction>>,

    /// Raw output embeddings (for embedding models)
    pub embeddings: Option<Vec<f32>>,

    /// Inference latency in milliseconds
    pub latency_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenPrediction {
    pub token: String,
    pub label: String,
    pub score: f32,
    pub start: usize,
    pub end: usize,
}

pub struct InferenceEngine;

impl InferenceEngine {
    #[instrument(skip(model))]
    pub fn infer(model: &LoadedModel, request: &InferenceRequest) -> Result<InferenceResult> {
        let start = std::time::Instant::now();

        let result = match model.model_type() {
            ModelType::Classification | ModelType::Sentiment => Self::classify(model, request)?,
            ModelType::TokenClassification => Self::token_classify(model, request)?,
            ModelType::Embedding => Self::embed(model, request)?,
            ModelType::Custom => Self::custom_inference(model, request)?,
        };

        let latency_ms = start.elapsed().as_millis() as u64;

        Ok(InferenceResult {
            latency_ms,
            ..result
        })
    }

    /// Classification inference (sentiment, topic, etc.)
    fn classify(model: &LoadedModel, request: &InferenceRequest) -> Result<InferenceResult> {
        let (input_ids, attention_mask) = Self::tokenize(model, request)?;

        // Run inference
        let outputs = model
            .session
            .run(inputs![
                "input_ids" => input_ids.view(),
                "attention_mask" => attention_mask.view(),
            ]?)
            .map_err(|e| ModelError::InferenceError(e.to_string()))?;

        // Extract logits
        let logits = outputs["logits"]
            .try_extract_tensor::<f32>()
            .map_err(|e| ModelError::InferenceError(format!("Failed to extract logits: {}", e)))?;

        let logits_view = logits.view();
        let logits_slice = logits_view
            .as_slice()
            .ok_or_else(|| ModelError::InferenceError("Logits not contiguous".to_string()))?;

        // Apply softmax to get probabilities
        let scores = Self::softmax(logits_slice);

        // Get predicted class
        let (label_id, score) = scores
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap())
            .unwrap();

        let label = model
            .labels()
            .and_then(|labels| labels.get(label_id))
            .cloned();

        debug!(
            "Classification result: label={:?}, score={:.4}",
            label, score
        );

        Ok(InferenceResult {
            label,
            label_id: Some(label_id),
            score: Some(*score),
            scores: Some(scores),
            tokens: None,
            embeddings: None,
            latency_ms: 0, // Will be set by caller
        })
    }

    /// Token classification (NER)
    fn token_classify(model: &LoadedModel, request: &InferenceRequest) -> Result<InferenceResult> {
        let (input_ids, attention_mask) = Self::tokenize(model, request)?;

        // Get tokens for alignment
        let tokenizer = model
            .tokenizer
            .as_ref()
            .ok_or_else(|| ModelError::TokenizationError("No tokenizer available".into()))?;

        let encoding = tokenizer
            .encode(request.text.as_str(), true)
            .map_err(|e| ModelError::TokenizationError(e.to_string()))?;

        // Run inference
        let outputs = model
            .session
            .run(inputs![
                "input_ids" => input_ids.view(),
                "attention_mask" => attention_mask.view(),
            ]?)
            .map_err(|e| ModelError::InferenceError(e.to_string()))?;

        // Extract logits [batch, seq_len, num_labels]
        let logits = outputs["logits"]
            .try_extract_tensor::<f32>()
            .map_err(|e| ModelError::InferenceError(format!("Failed to extract logits: {}", e)))?;

        let shape = logits.shape();
        let seq_len = shape[1];
        let num_labels = shape[2];

        let logits_view = logits.view();
        let logits_slice = logits_view
            .as_slice()
            .ok_or_else(|| ModelError::InferenceError("Logits not contiguous".to_string()))?;

        // Get predictions for each token
        let mut token_predictions = Vec::new();

        for i in 0..seq_len {
            let offset = i * num_labels;
            let token_logits = &logits_slice[offset..offset + num_labels];
            let scores = Self::softmax(token_logits);

            let (label_id, score) = scores
                .iter()
                .enumerate()
                .max_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap())
                .unwrap();

            let label = model
                .labels()
                .and_then(|labels| labels.get(label_id))
                .cloned()
                .unwrap_or_else(|| format!("LABEL_{}", label_id));

            // Get token text and offsets
            if let Some((start, end)) = encoding.get_offsets()[i] {
                let token_text = encoding.get_tokens()[i].clone();

                // Skip special tokens and low-confidence predictions
                if !token_text.starts_with('[') && *score > 0.5 {
                    token_predictions.push(TokenPrediction {
                        token: token_text,
                        label,
                        score: *score,
                        start,
                        end,
                    });
                }
            }
        }

        debug!("NER result: {} tokens predicted", token_predictions.len());

        Ok(InferenceResult {
            label: None,
            label_id: None,
            score: None,
            scores: None,
            tokens: Some(token_predictions),
            embeddings: None,
            latency_ms: 0,
        })
    }

    /// Embedding inference
    fn embed(model: &LoadedModel, request: &InferenceRequest) -> Result<InferenceResult> {
        let (input_ids, attention_mask) = Self::tokenize(model, request)?;

        // Run inference
        let outputs = model
            .session
            .run(inputs![
                "input_ids" => input_ids.view(),
                "attention_mask" => attention_mask.view(),
            ]?)
            .map_err(|e| ModelError::InferenceError(e.to_string()))?;

        // Extract last_hidden_state or pooler_output
        let embeddings = if let Ok(pooler) = outputs["pooler_output"].try_extract_tensor::<f32>() {
            pooler
        } else if let Ok(hidden) = outputs["last_hidden_state"].try_extract_tensor::<f32>() {
            hidden
        } else {
            return Err(ModelError::InferenceError(
                "No embeddings found in output".into(),
            ));
        };

        let embeddings_view = embeddings.view();
        let embeddings_slice = embeddings_view
            .as_slice()
            .ok_or_else(|| ModelError::InferenceError("Embeddings not contiguous".to_string()))?;

        debug!("Embedding result: {} dimensions", embeddings_slice.len());

        Ok(InferenceResult {
            label: None,
            label_id: None,
            score: None,
            scores: None,
            tokens: None,
            embeddings: Some(embeddings_slice.to_vec()),
            latency_ms: 0,
        })
    }

    /// Custom inference (flexible output)
    fn custom_inference(
        model: &LoadedModel,
        request: &InferenceRequest,
    ) -> Result<InferenceResult> {
        // For custom models, just run classification logic
        Self::classify(model, request)
    }

    /// Tokenize input text
    fn tokenize(
        model: &LoadedModel,
        request: &InferenceRequest,
    ) -> Result<(Array2<i64>, Array2<i64>)> {
        let tokenizer = model
            .tokenizer
            .as_ref()
            .ok_or_else(|| ModelError::TokenizationError("No tokenizer available".into()))?;

        let max_length = request
            .max_length
            .unwrap_or(model.max_tokens())
            .min(model.max_tokens());

        // Tokenize
        let mut encoding = tokenizer
            .encode(request.text.as_str(), true)
            .map_err(|e| ModelError::TokenizationError(e.to_string()))?;

        // Truncate if needed
        if encoding.len() > max_length {
            encoding.truncate(max_length, 0, tokenizers::TruncationDirection::Right);
        }

        let input_ids = encoding.get_ids();
        let attention_mask = encoding.get_attention_mask();

        // Convert to ndarray
        let input_ids_array = Array2::from_shape_vec(
            (1, input_ids.len()),
            input_ids.iter().map(|&id| id as i64).collect(),
        )
        .map_err(|e| ModelError::TokenizationError(e.to_string()))?;

        let attention_mask_array = Array2::from_shape_vec(
            (1, attention_mask.len()),
            attention_mask.iter().map(|&mask| mask as i64).collect(),
        )
        .map_err(|e| ModelError::TokenizationError(e.to_string()))?;

        Ok((input_ids_array, attention_mask_array))
    }

    /// Apply softmax to logits
    fn softmax(logits: &[f32]) -> Vec<f32> {
        let max = logits.iter().fold(f32::NEG_INFINITY, |a, &b| a.max(b));
        let exp_sum: f32 = logits.iter().map(|&x| (x - max).exp()).sum();
        logits.iter().map(|&x| (x - max).exp() / exp_sum).collect()
    }
}
