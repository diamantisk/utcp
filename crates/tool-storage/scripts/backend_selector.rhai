// =========================================================
// Backend Selection Logic - Rhai Script
// =========================================================
// This script is called for every upload request to determine
// which storage backend to use. It has access to:
// - user: { id, tier, region, ... }
// - file: { filename, size_bytes, content_type, ... }
// - backends: [{ id, cost_per_gb, max_file_size_bytes, ... }]
// - env: { mode, ... }

fn select_backend(user, file, backends, env) {
    log_debug("=== Backend Selection Started ===");
    log_debug(`User: ${user.id}, Tier: ${user.tier}`);
    log_debug(`File: ${file.filename}, Size: ${file.size_bytes} bytes`);
    
    // ===== RULE 1: Development Mode Override =====
    if env.mode == "development" {
        log_debug("Development mode detected - routing to minio-dev");
        return "minio-dev";
    }
    
    // ===== RULE 2: Explicit Backend Override =====
    // Allow users to specify backend (e.g., for testing)
    if user.preferred_backend != "" {
        log_debug(`User explicitly requested backend: ${user.preferred_backend}`);
        if backend_exists(backends, user.preferred_backend) {
            return user.preferred_backend;
        } else {
            log_debug("Requested backend not found, falling back to default");
        }
    }
    
    // ===== RULE 3: Free Tier Users → Cost Optimization =====
    if user.tier == "free" {
        log_debug("Free tier user - selecting cheapest backend");
        let cheapest = get_cheapest_backend(backends, file.size_bytes);
        if cheapest != "" {
            return cheapest;
        }
    }
    
    // ===== RULE 4: Large Files → High Capacity Backend =====
    let size_mb = file.size_bytes / (1024 * 1024);
    if size_mb > 500 {
        log_debug(`Very large file (${size_mb}MB) - using wasabi-hot`);
        return "wasabi-hot";  // 10GB limit, cheap
    }
    
    if size_mb > 100 {
        log_debug(`Large file (${size_mb}MB) - using hetzner-eu`);
        return "hetzner-eu";  // 5GB limit, cheap
    }
    
    // ===== RULE 5: Premium Users + CDN → Cloudflare R2 =====
    if user.tier == "premium" && file.content_type.contains("video/") {
        log_debug("Premium user with video - using cloudflare-r2 for CDN");
        return "cloudflare-r2";
    }
    
    // ===== RULE 6: Small Premium Files → High Performance =====
    if user.tier == "premium" && size_mb < 50 {
        log_debug("Premium user with small file - using aws-prod");
        return "aws-prod";
    }
    
    // ===== RULE 7: Geographic Routing =====
    if user.region == "eu" {
        log_debug("EU user - preferring EU-based backends");
        if size_mb < 100 {
            return "aws-prod";  // eu-central-1
        } else {
            return "hetzner-eu";  // German datacenter
        }
    }
    
    // ===== RULE 8: Content Type Based Routing =====
    if file.content_type.contains("video/") {
        log_debug("Video content - using high-bandwidth backend");
        return "cloudflare-r2";  // Zero egress
    }
    
    // ===== RULE 9: Cost Calculation for Medium Files =====
    if size_mb > 10 && size_mb < 100 {
        let best = select_by_cost(backends, file.size_bytes, user.tier);
        if best != "" {
            log_debug(`Cost-optimized selection: ${best}`);
            return best;
        }
    }
    
    // ===== DEFAULT: Production Backend =====
    log_debug("No specific rule matched - using default aws-prod");
    return "aws-prod";
}

// ============ Helper Functions ============

fn backend_exists(backends, backend_id) {
    for backend in backends {
        if backend.id == backend_id {
            return true;
        }
    }
    return false;
}

fn get_cheapest_backend(backends, file_size) {
    let min_cost = 999999.0;
    let best_id = "";
    
    for backend in backends {
        // Skip if file too large for backend
        if file_size > backend.max_file_size_bytes {
            continue;
        }
        
        let size_gb = file_size / (1024.0 * 1024.0 * 1024.0);
        let cost = size_gb * backend.cost_per_gb;
        
        if cost < min_cost {
            min_cost = cost;
            best_id = backend.id;
        }
    }
    
    return best_id;
}

fn select_by_cost(backends, file_size, user_tier) {
    // For paying users, balance cost vs performance
    let size_gb = file_size / (1024.0 * 1024.0 * 1024.0);
    let mut candidates = [];
    
    for backend in backends {
        if file_size <= backend.max_file_size_bytes {
            let cost = size_gb * backend.cost_per_gb;
            candidates.push(#{
                id: backend.id,
                cost: cost,
                performance: backend.performance_tier
            });
        }
    }
    
    // Premium users: prefer high performance if cost difference < 10%
    if user_tier == "premium" {
        candidates.sort(|a, b| a.cost - b.cost);
        if candidates.len() > 1 {
            let cheapest_cost = candidates[0].cost;
            for candidate in candidates {
                if candidate.performance == "high" && candidate.cost < cheapest_cost * 1.1 {
                    return candidate.id;
                }
            }
        }
    }
    
    // Otherwise, pure cost optimization
    let mut best = "";
    let mut min_cost = 999999.0;
    for candidate in candidates {
        if candidate.cost < min_cost {
            min_cost = candidate.cost;
            best = candidate.id;
        }
    }
    
    return best;
}

fn calculate_cost(file_size_bytes, cost_per_gb) {
    let size_gb = file_size_bytes / (1024.0 * 1024.0 * 1024.0);
    return size_gb * cost_per_gb;
}