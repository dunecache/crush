//! Canonical prompt representation (Stage O architecture, phase P1).
//!
//! Go sends **two** system messages per request: the provider's
//! `system_prompt_prefix`, then the rendered scaffold, which already carries
//! the environment block, the MCP instructions and the agent instructions
//! (`internal/agent/agent.go:1168`, `:1014-1022`). The supervisor instead
//! folded every instruction into the user prompt, because its
//! [`ProviderRequest`](crate::provider::ProviderRequest) had no system channel
//! and all five adapters dropped `role:"system"` turns.
//!
//! This module is the provider-neutral carrier: an ordered list of
//! [`PromptSection`]s, each with a provenance `name` so a differential reports
//! *which* section is missing instead of "the prompt differs". Adapters map the
//! list into their own native field — Anthropic/Bedrock `system` blocks, Google
//! `systemInstruction`, OpenAI chat `role:"system"` messages, Responses
//! `instructions` — and never concatenate the transcript into one string.
//!
//! The change is behaviour-neutral until a caller populates
//! `ProviderRequest::system`: the list defaults to empty and every adapter only
//! writes its system field when a non-blank section exists. Populating it for a
//! run is the next phase and requires the Go differential first.

use serde_json::{Value, json};

/// The role an instruction section plays. Only `System` exists: Go emits no
/// developer/instruction role, so introducing one here would create a
/// divergence the differential would then have to whitelist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum InstructionRole {
    /// A top-level system instruction.
    #[default]
    System,
}

impl InstructionRole {
    /// The wire name of this role.
    pub fn as_str(self) -> &'static str {
        match self {
            InstructionRole::System => "system",
        }
    }
}

/// One ordered instruction section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptSection {
    /// Provenance label, e.g. `provider_prefix`, `scaffold`, `mcp`,
    /// `agent_instructions`. Used by differential reports; never sent on the
    /// wire.
    pub name: String,
    /// The role the section is emitted under.
    pub role: InstructionRole,
    /// The section text, verbatim.
    pub text: String,
    /// Whether providers that support prompt caching should mark this section
    /// (Go marks the last system message, `agent.go:1013-1022`). Adapters that
    /// have no cache marker ignore the flag rather than dropping the section.
    pub cache: bool,
}

impl PromptSection {
    /// A system section with the given provenance name.
    pub fn system(name: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            role: InstructionRole::System,
            text: text.into(),
            cache: false,
        }
    }

    /// Marks this section as cacheable.
    pub fn cached(mut self) -> Self {
        self.cache = true;
        self
    }

    /// Whether the section carries nothing but whitespace. Blank sections are
    /// dropped by every mapping so an empty scaffold cannot produce an empty
    /// system message, which some providers reject.
    pub fn is_empty(&self) -> bool {
        self.text.trim().is_empty()
    }
}

/// The ordered instruction sections of one provider step.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemPrompt {
    /// Sections in the order Go emits them: provider prefix first, scaffold
    /// (with MCP instructions and agent instructions inside) second.
    pub sections: Vec<PromptSection>,
}

impl SystemPrompt {
    /// Builds a prompt from sections in emission order.
    pub fn new(sections: Vec<PromptSection>) -> Self {
        Self { sections }
    }

    /// Appends a section.
    pub fn push(&mut self, section: PromptSection) {
        self.sections.push(section);
    }

    /// Whether every section is blank (or there are none). Adapters use this,
    /// not `sections.is_empty()`, so a blank scaffold emits no system field.
    pub fn is_empty(&self) -> bool {
        self.sections.iter().all(PromptSection::is_empty)
    }

    /// The non-blank sections in emission order.
    pub fn non_empty(&self) -> impl Iterator<Item = &PromptSection> {
        self.sections.iter().filter(|section| !section.is_empty())
    }

    /// The sections joined as one text, for providers that take a single
    /// instruction string. Sections are separated by a blank line, which is how
    /// Go's two system messages read when concatenated by a provider.
    pub fn render(&self) -> String {
        let mut out = String::new();
        for section in self.non_empty() {
            if !out.is_empty() {
                out.push_str("\n\n");
            }
            out.push_str(&section.text);
        }
        out
    }

    /// How many non-blank sections ask to be cached.
    pub fn cached_sections(&self) -> usize {
        self.non_empty().filter(|section| section.cache).count()
    }
}

/// Anthropic/Bedrock shape: the top-level `system` field as text blocks, in
/// order, with `cache_control` on the sections Go would mark
/// (`liteprovider/anthropic/request.go:235-290`).
pub fn anthropic_system_blocks(system: &SystemPrompt) -> Option<Vec<Value>> {
    if system.is_empty() {
        return None;
    }
    let blocks: Vec<Value> = system
        .non_empty()
        .map(|section| {
            let mut block = json!({"type": "text", "text": section.text.clone()});
            if section.cache {
                block["cache_control"] = json!({"type": "ephemeral"});
            }
            block
        })
        .collect();
    Some(blocks)
}

/// OpenAI chat shape: one `role:"system"` message per section, prepended to the
/// transcript (`liteprovider/openai/chat_prompt.go:20`).
pub fn openai_system_messages(system: &SystemPrompt) -> Vec<Value> {
    system
        .non_empty()
        .map(|section| json!({"role": "system", "content": section.text.clone()}))
        .collect()
}

/// Google/Vertex shape: a single `systemInstruction` object
/// (`liteprovider/google/request.go:16,234`). Gemma models relocate it into the
/// first user turn instead; that relocation stays in the adapter, which knows
/// the model.
pub fn google_system_instruction(system: &SystemPrompt) -> Option<Value> {
    if system.is_empty() {
        return None;
    }
    Some(json!({"parts": [{"text": system.render()}]}))
}

/// Responses shape: the collected instruction text
/// (`liteprovider/openai/responses_prompt.go:37-45`). The exact target field is
/// still open (Stage O O-6); this helper returns the text so the adapter can
/// place it once that is settled by the S20e differential.
pub fn responses_instructions(system: &SystemPrompt) -> Option<String> {
    if system.is_empty() {
        return None;
    }
    Some(system.render())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prefix_and_scaffold() -> SystemPrompt {
        SystemPrompt::new(vec![
            PromptSection::system("provider_prefix", "you are crush").cached(),
            PromptSection::system("scaffold", "environment etc"),
        ])
    }

    #[test]
    fn empty_prompt_emits_nothing() {
        let empty = SystemPrompt::default();
        assert!(empty.is_empty());
        assert_eq!(empty.render(), "");
        assert_eq!(anthropic_system_blocks(&empty), None);
        assert!(openai_system_messages(&empty).is_empty());
        assert_eq!(google_system_instruction(&empty), None);
        assert_eq!(responses_instructions(&empty), None);
    }

    #[test]
    fn blank_sections_are_dropped_not_emitted_empty() {
        let prompt = SystemPrompt::new(vec![
            PromptSection::system("provider_prefix", "   "),
            PromptSection::system("scaffold", "body"),
        ]);
        assert!(!prompt.is_empty());
        assert_eq!(prompt.render(), "body");
        assert_eq!(
            openai_system_messages(&prompt),
            vec![json!({"role": "system", "content": "body"})]
        );
        let all_blank = SystemPrompt::new(vec![PromptSection::system("scaffold", "\n")]);
        assert!(all_blank.is_empty());
        assert_eq!(anthropic_system_blocks(&all_blank), None);
    }

    #[test]
    fn sections_keep_their_order_and_join_with_a_blank_line() {
        let prompt = prefix_and_scaffold();
        assert_eq!(prompt.render(), "you are crush\n\nenvironment etc");
        let names: Vec<&str> = prompt.non_empty().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["provider_prefix", "scaffold"]);
        assert_eq!(prompt.cached_sections(), 1);
    }

    #[test]
    fn anthropic_blocks_carry_cache_control_only_where_marked() {
        let blocks = anthropic_system_blocks(&prefix_and_scaffold()).expect("blocks");
        assert_eq!(
            blocks,
            vec![
                json!({
                    "type": "text",
                    "text": "you are crush",
                    "cache_control": {"type": "ephemeral"},
                }),
                json!({"type": "text", "text": "environment etc"}),
            ]
        );
    }

    #[test]
    fn openai_emits_one_system_message_per_section() {
        assert_eq!(
            openai_system_messages(&prefix_and_scaffold()),
            vec![
                json!({"role": "system", "content": "you are crush"}),
                json!({"role": "system", "content": "environment etc"}),
            ]
        );
    }

    #[test]
    fn google_and_responses_collapse_to_one_instruction_text() {
        let prompt = prefix_and_scaffold();
        assert_eq!(
            google_system_instruction(&prompt),
            Some(json!({"parts": [{"text": "you are crush\n\nenvironment etc"}]}))
        );
        assert_eq!(
            responses_instructions(&prompt),
            Some("you are crush\n\nenvironment etc".to_string())
        );
    }

    #[test]
    fn role_wire_name_is_system() {
        assert_eq!(InstructionRole::System.as_str(), "system");
        assert_eq!(InstructionRole::default(), InstructionRole::System);
        assert_eq!(PromptSection::system("n", "t").role.as_str(), "system");
    }
}
