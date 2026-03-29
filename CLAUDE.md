# Claude Code Project Configuration

## Model Usage Policy

Use different models based on task type to optimize cost.

### Opus (default) — Implementation, debugging, decision-making
- Writing and modifying code
- Bug fixing and debugging
- Architecture decisions

### Sonnet — Exploration, review, search
- Codebase exploration (`subagent_type="Explore"` must use `model="sonnet"`)
- Code review and security audit (must use `model="sonnet"`)
- File search and pattern matching
- Document translation

### Haiku — Simple tasks
- Simple file listing
- Basic grep/search

**Always specify the model parameter when launching Agent:**
```
# Exploration / review tasks
Agent(subagent_type="Explore", model="sonnet", ...)
Agent(description="Review code", model="sonnet", ...)

# Implementation tasks
Agent(model="opus", ...)  # or use default
```

## Project Conventions

- Package: `com.gnu.bangbang`
- Language: Java 17
- Build: Maven
- Test: JUnit 5
- Korean comments in code
- Bilingual documentation: Korean (`docs/`, `README.md`) + English (`docs/en/`, `README.en.md`)
- Documentation file naming: kebab-case (e.g., `format-guide.md`, `decision-log.md`)
- Git: do not commit `.env`, `target/`, IDE files
