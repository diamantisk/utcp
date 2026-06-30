use axum::{
    extract::Request,
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use governor::{
    clock::DefaultClock,
    state::{InMemoryState, NotKeyed},
    Quota, RateLimiter,
};
use std::{num::NonZeroU32, sync::Arc};
use crate::models::ErrorResponse;

/// Rate limiter middleware
pub struct RateLimiterMiddleware {
    limiter: Arc<RateLimiter<NotKeyed, InMemoryState, DefaultClock>>,
}

impl RateLimiterMiddleware {
    pub fn new(requests_per_minute: u32, burst: u32) -> Self {
        let quota = Quota::per_minute(NonZeroU32::new(requests_per_minute).unwrap())
            .allow_burst(NonZeroU32::new(burst).unwrap());
        let limiter = Arc::new(RateLimiter::direct(quota));

        Self { limiter }
    }

    pub async fn middleware(
        &self,
        request: Request,
        next: Next,
    ) -> Result<Response, StatusCode> {
        match self.limiter.check() {
            Ok(_) => Ok(next.run(request).await),
            Err(_) => {
                let error = ErrorResponse::new(
                    "rate_limited",
                    "Too many requests. Please try again later.",
                );
                Ok((StatusCode::TOO_MANY_REQUESTS, Json(error)).into_response())
            }
        }
    }
}

/// CORS middleware configuration
pub fn cors_layer() -> tower_http::cors::CorsLayer {
    use tower_http::cors::{Any, CorsLayer};

    CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any)
}
