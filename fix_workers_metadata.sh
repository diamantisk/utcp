#!/bin/bash

# Script to add metadata_v2: None to all workers

# tool-inspector
sed -i.bak '/access: Some(AccessPolicy {/,/}),$/a\
        metadata_v2: None,' /Volumes/TWOTERRA/PROJECTS/UTCP/crates/tool-inspector/src/main.rs

# tool-webhook-ingress
sed -i.bak '/access: Some(AccessPolicy {/,/}),$/a\
        metadata_v2: None,' /Volumes/TWOTERRA/PROJECTS/UTCP/crates/tool-webhook-ingress/src/main.rs

# tool-webhook-processor
sed -i.bak '/access: Some(AccessPolicy {/,/}),$/a\
        metadata_v2: None,' /Volumes/TWOTERRA/PROJECTS/UTCP/crates/tool-webhook-processor/src/main.rs

echo "Done! Now run: find crates -name '*.bak' -delete"
