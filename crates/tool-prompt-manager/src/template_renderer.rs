use handlebars::{Handlebars, RenderError};
use serde_json::Value;
use std::collections::HashMap;

pub struct TemplateRenderer {
    handlebars: Handlebars<'static>,
}

impl TemplateRenderer {
    pub fn new() -> Self {
        let mut handlebars = Handlebars::new();

        // Register custom helpers
        handlebars.register_helper("upper", Box::new(upper_helper));
        handlebars.register_helper("lower", Box::new(lower_helper));
        handlebars.register_helper("truncate", Box::new(truncate_helper));

        // Strict mode: error on missing variables
        handlebars.set_strict_mode(false); // Allow missing variables for flexibility

        Self { handlebars }
    }

    pub fn render(
        &self,
        template: &str,
        variables: &HashMap<String, Value>,
    ) -> Result<String, String> {
        self.handlebars
            .render_template(template, variables)
            .map_err(|e| format!("Template rendering error: {}", e))
    }

    pub fn validate_template(&self, template: &str) -> Result<(), String> {
        // Try to render with empty variables to check syntax
        self.handlebars
            .render_template(template, &HashMap::<String, Value>::new())
            .map(|_| ())
            .map_err(|e| format!("Template validation error: {}", e))
    }
}

impl Default for TemplateRenderer {
    fn default() -> Self {
        Self::new()
    }
}

// Custom helper: {{upper text}}
fn upper_helper(
    h: &handlebars::Helper,
    _: &Handlebars,
    _: &handlebars::Context,
    _: &mut handlebars::RenderContext,
    out: &mut dyn handlebars::Output,
) -> Result<(), RenderError> {
    let param = h
        .param(0)
        .ok_or_else(|| RenderError::new("upper helper requires 1 parameter"))?;

    let text = param.value().as_str().unwrap_or("");
    out.write(&text.to_uppercase())?;
    Ok(())
}

// Custom helper: {{lower text}}
fn lower_helper(
    h: &handlebars::Helper,
    _: &Handlebars,
    _: &handlebars::Context,
    _: &mut handlebars::RenderContext,
    out: &mut dyn handlebars::Output,
) -> Result<(), RenderError> {
    let param = h
        .param(0)
        .ok_or_else(|| RenderError::new("lower helper requires 1 parameter"))?;

    let text = param.value().as_str().unwrap_or("");
    out.write(&text.to_lowercase())?;
    Ok(())
}

// Custom helper: {{truncate text 100}}
fn truncate_helper(
    h: &handlebars::Helper,
    _: &Handlebars,
    _: &handlebars::Context,
    _: &mut handlebars::RenderContext,
    out: &mut dyn handlebars::Output,
) -> Result<(), RenderError> {
    let text_param = h
        .param(0)
        .ok_or_else(|| RenderError::new("truncate helper requires 2 parameters"))?;

    let limit_param = h
        .param(1)
        .ok_or_else(|| RenderError::new("truncate helper requires 2 parameters"))?;

    let text = text_param.value().as_str().unwrap_or("");
    let limit = limit_param.value().as_u64().unwrap_or(100) as usize;

    if text.len() > limit {
        let truncated: String = text.chars().take(limit).collect();
        out.write(&format!("{}...", truncated))?;
    } else {
        out.write(text)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_simple_render() {
        let renderer = TemplateRenderer::new();
        let template = "Hello {{name}}!";
        let mut vars = HashMap::new();
        vars.insert("name".to_string(), json!("World"));

        let result = renderer.render(template, &vars).unwrap();
        assert_eq!(result, "Hello World!");
    }

    #[test]
    fn test_multiple_variables() {
        let renderer = TemplateRenderer::new();
        let template = "{{greeting}} {{name}}, you have {{count}} messages.";
        let mut vars = HashMap::new();
        vars.insert("greeting".to_string(), json!("Hello"));
        vars.insert("name".to_string(), json!("Alice"));
        vars.insert("count".to_string(), json!(5));

        let result = renderer.render(template, &vars).unwrap();
        assert_eq!(result, "Hello Alice, you have 5 messages.");
    }

    #[test]
    fn test_conditionals() {
        let renderer = TemplateRenderer::new();
        let template = "{{#if premium}}Premium user{{else}}Free user{{/if}}";

        let mut vars = HashMap::new();
        vars.insert("premium".to_string(), json!(true));
        assert_eq!(renderer.render(template, &vars).unwrap(), "Premium user");

        vars.insert("premium".to_string(), json!(false));
        assert_eq!(renderer.render(template, &vars).unwrap(), "Free user");
    }

    #[test]
    fn test_loops() {
        let renderer = TemplateRenderer::new();
        let template = "Items: {{#each items}}{{this}}, {{/each}}";
        let mut vars = HashMap::new();
        vars.insert("items".to_string(), json!(["apple", "banana", "cherry"]));

        let result = renderer.render(template, &vars).unwrap();
        assert_eq!(result, "Items: apple, banana, cherry, ");
    }

    #[test]
    fn test_upper_helper() {
        let renderer = TemplateRenderer::new();
        let template = "{{upper name}}";
        let mut vars = HashMap::new();
        vars.insert("name".to_string(), json!("alice"));

        let result = renderer.render(template, &vars).unwrap();
        assert_eq!(result, "ALICE");
    }

    #[test]
    fn test_lower_helper() {
        let renderer = TemplateRenderer::new();
        let template = "{{lower name}}";
        let mut vars = HashMap::new();
        vars.insert("name".to_string(), json!("ALICE"));

        let result = renderer.render(template, &vars).unwrap();
        assert_eq!(result, "alice");
    }

    #[test]
    fn test_truncate_helper() {
        let renderer = TemplateRenderer::new();
        let template = "{{truncate text 10}}";
        let mut vars = HashMap::new();
        vars.insert("text".to_string(), json!("This is a very long text"));

        let result = renderer.render(template, &vars).unwrap();
        assert_eq!(result, "This is a ...");
    }

    #[test]
    fn test_missing_variable() {
        let renderer = TemplateRenderer::new();
        let template = "Hello {{name}}!";
        let vars = HashMap::new(); // missing "name"

        // Should not error with strict_mode(false)
        let result = renderer.render(template, &vars).unwrap();
        assert_eq!(result, "Hello !");
    }

    #[test]
    fn test_nested_structure() {
        let renderer = TemplateRenderer::new();
        let template = "User: {{user.name}} ({{user.email}})";
        let mut vars = HashMap::new();
        vars.insert(
            "user".to_string(),
            json!({"name": "Alice", "email": "alice@example.com"}),
        );

        let result = renderer.render(template, &vars).unwrap();
        assert_eq!(result, "User: Alice (alice@example.com)");
    }
}
