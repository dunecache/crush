package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/crush/internal/client"
	"github.com/charmbracelet/crush/internal/config"
	"github.com/charmbracelet/crush/internal/login"
	"github.com/charmbracelet/crush/internal/oauth/copilot"
	"github.com/charmbracelet/crush/internal/workspace"
	"github.com/pkg/browser"
	"github.com/spf13/cobra"
)

var loginCmd = &cobra.Command{
	Aliases: []string{"auth"},
	Use:     "login [platform]",
	Short:   "Login Crush to a platform",
	Long: `Login Crush to a specified platform.
	The platform should be provided as an argument.
	Available platforms are: hyper, copilot, openai (chatgpt), grok (xai).`,
	Example: `
	# Authenticate with Charm Hyper
	crush login

	# Authenticate with GitHub Copilot
	crush login copilot

	# Authenticate with a ChatGPT (OpenAI) account
	crush login openai

	# Authenticate with a Grok (xAI) account
	crush login grok

	# Force re-authentication even if already logged in
	crush login -f copilot
	`,
	ValidArgs: []cobra.Completion{
		"hyper",
		"copilot",
		"github",
		"github-copilot",
		"openai",
		"chatgpt",
		"grok",
		"xai",
	},
	Args: cobra.MaximumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		provider := "hyper"
		if len(args) > 0 {
			provider = args[0]
		}
		force, _ := cmd.Flags().GetBool("force")
		// Rust-supervisor mode (client/server workspace against the
		// Rust supervisor): copilot/openai/grok run as a thin client
		// of the supervisor's login endpoints. Hyperlogin stays an
		// in-process Go flow in every mode (task-4 builder ruling),
		// and go/local mode keeps the in-process flows untouched.
		if provider != "hyper" {
			rust, err := loginUsesRustServer(cmd)
			if err != nil {
				return err
			}
			if rust {
				return runThinLogin(cmd, provider, force)
			}
		}

		ws, cleanup, err := setupWorkspaceWithProgressBar(cmd)
		if err != nil {
			return err
		}
		defer cleanup()
		switch provider {
		case "hyper":
			return loginHyper(ws, force)
		case "copilot", "github", "github-copilot":
			return loginCopilot(ws, force)
		case "openai", "chatgpt":
			return loginOpenAI(ws, force)
		case "grok", "xai":
			return loginGrok(ws, force)
		default:
			return fmt.Errorf("unknown platform: %s", args[0])
		}
	},
}

func init() {
	loginCmd.Flags().BoolP("force", "f", false, "Force re-authentication even if already logged in")
}

func loginHyper(ws workspace.Workspace, force bool) error {
	if !force {
		cfg := ws.Config()
		if cfg != nil {
			if pc, ok := cfg.Providers.Get("hyper"); ok && pc.OAuthToken != nil {
				fmt.Println("You are already logged in to Hyper.")
				fmt.Println("Use --force to re-authenticate.")
				return nil
			}
		}
	}

	ctx := getLoginContext()
	token, err := login.Run(ctx, login.PlatformHyper)
	if err != nil {
		return err
	}

	if err := ws.SetProviderAPIKey(config.ScopeGlobal, "hyper", token); err != nil {
		return err
	}

	fmt.Println()
	fmt.Println("You're now authenticated with Hyper!")
	return nil
}

func loginCopilot(ws workspace.Workspace, force bool) error {
	if !force {
		cfg := ws.Config()
		if cfg != nil {
			if pc, ok := cfg.Providers.Get("copilot"); ok && pc.OAuthToken != nil {
				fmt.Println("You are already logged in to GitHub Copilot.")
				fmt.Println("Use --force to re-authenticate.")
				return nil
			}
		}
	}

	ctx := getLoginContext()

	if diskToken, hasDiskToken := copilot.RefreshTokenFromDisk(); hasDiskToken {
		fmt.Println("Found existing GitHub Copilot token on disk. Using it to authenticate...")
		token, err := copilot.RefreshToken(ctx, diskToken)
		if err != nil {
			return fmt.Errorf("unable to refresh token from disk: %w", err)
		}
		if err := ws.SetProviderAPIKey(config.ScopeGlobal, "copilot", token); err != nil {
			return err
		}
		fmt.Println()
		fmt.Println("You're now authenticated with GitHub Copilot!")
		return nil
	}

	token, err := login.Run(ctx, login.PlatformCopilot)
	if err != nil {
		if errors.Is(err, copilot.ErrNotAvailable) {
			fmt.Println()
			fmt.Println("GitHub Copilot is unavailable for this account. To signup, go to the following page:")
			fmt.Println()
			lipgloss.Println(lipgloss.NewStyle().Hyperlink(copilot.SignupURL, "id=copilot-signup").Render(copilot.SignupURL))
			fmt.Println()
			fmt.Println("You may be able to request free access if eligible. For more information, see:")
			fmt.Println()
			lipgloss.Println(lipgloss.NewStyle().Hyperlink(copilot.FreeURL, "id=copilot-free").Render(copilot.FreeURL))
		}
		return err
	}

	if err := ws.SetProviderAPIKey(config.ScopeGlobal, "copilot", token); err != nil {
		return err
	}

	fmt.Println()
	fmt.Println("You're now authenticated with GitHub Copilot!")
	return nil
}

func loginOpenAI(ws workspace.Workspace, force bool) error {
	if !force {
		cfg := ws.Config()
		if cfg != nil {
			if pc, ok := cfg.Providers.Get("openai"); ok && pc.OAuthToken != nil {
				fmt.Println("You are already logged in to OpenAI with a ChatGPT account.")
				fmt.Println("Use --force to re-authenticate.")
				return nil
			}
		}
	}

	ctx := getLoginContext()
	token, err := login.Run(ctx, login.PlatformOpenAI)
	if err != nil {
		return err
	}

	if err := ws.SetProviderAPIKey(config.ScopeGlobal, "openai", token); err != nil {
		return err
	}

	fmt.Println()
	fmt.Println("You're now authenticated with your ChatGPT account!")
	return nil
}

func loginGrok(ws workspace.Workspace, force bool) error {
	if !force {
		cfg := ws.Config()
		if cfg != nil {
			if pc, ok := cfg.Providers.Get("xai"); ok && pc.OAuthToken != nil {
				fmt.Println("You are already logged in to xAI with a Grok account.")
				fmt.Println("Use --force to re-authenticate.")
				return nil
			}
		}
	}

	ctx := getLoginContext()
	token, err := login.Run(ctx, login.PlatformGrok)
	if err != nil {
		return err
	}

	if err := ws.SetProviderAPIKey(config.ScopeGlobal, "xai", token); err != nil {
		return err
	}

	fmt.Println()
	fmt.Println("You're now authenticated with your Grok account!")
	return nil
}

func getLoginContext() context.Context {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, os.Kill)
	go func() {
		<-ctx.Done()
		cancel()
	}()
	return ctx
}

// loginViaRust pins the thin-client branching decision: only a
// client/server workspace talking to the Rust supervisor uses the
// login endpoints. CRUSH_SUPERVISOR=go (and Windows, where the
// mode resolves to go) keeps the in-process flows, as does local
// mode.
func loginViaRust(clientServer bool, mode string) bool {
	return clientServer && mode == "rust"
}

// loginUsesRustServer resolves the thin-client decision from the
// existing seams: clientServerMode (workspace transport) and
// supervisorMode (CRUSH_SUPERVISOR selection).
func loginUsesRustServer(cmd *cobra.Command) (bool, error) {
	clientServer, _, err := clientServerMode(cmd)
	if err != nil {
		return false, err
	}
	if !clientServer {
		return false, nil
	}
	mode, err := supervisorMode()
	if err != nil {
		return false, err
	}
	return loginViaRust(clientServer, mode), nil
}

// runThinLogin connects as a client/server workspace and drives
// the supervisor's login endpoints, mirroring the plain
// (non-TUI) login.Run output shapes.
func runThinLogin(cmd *cobra.Command, provider string, force bool) error {
	c, ws, cleanup, err := connectToServer(cmd)
	if err != nil {
		return err
	}
	defer cleanup()
	return thinLogin(getLoginContext(), c, ws.ID, provider, force, os.Stdout, browser.OpenURL)
}

// loginStartMessage mirrors internal/login's plain-flow start
// lines per platform argument.
func loginStartMessage(provider string) string {
	switch provider {
	case "copilot", "github", "github-copilot":
		return "Requesting device code from GitHub..."
	default:
		return "Starting browser authorization..."
	}
}

// loginSuccessMessage mirrors the per-provider success lines in
// loginCopilot/loginOpenAI/loginGrok, keyed by the persisted
// provider id the server reports.
func loginSuccessMessage(providerID string) string {
	switch providerID {
	case "copilot":
		return "You're now authenticated with GitHub Copilot!"
	case "openai":
		return "You're now authenticated with your ChatGPT account!"
	default:
		return "You're now authenticated with your Grok account!"
	}
}

// thinLogin runs one login against a Rust supervisor: initiate,
// print the user-action lines (code, URL), open the browser, then
// poll until the flow completes or fails. Cancellation abandons
// the server-side flow before returning.
func thinLogin(ctx context.Context, c *client.Client, workspaceID, provider string, force bool, out io.Writer, openURL func(string) error) error {
	resp, err := c.LoginInitiate(ctx, workspaceID, provider, force)
	if err != nil {
		if ctx.Err() != nil {
			// Ctrl-C raced the initiation: the flow may exist
			// server-side, so abandon it best-effort on a fresh
			// context instead of orphaning the pending slot.
			_ = c.LoginCancel(context.Background(), workspaceID, provider)
			return ctx.Err()
		}
		return err
	}
	switch resp.Status {
	case "already_logged_in":
		fmt.Fprintln(out, resp.Message)
		return nil
	case "complete":
		// Copilot disk-token shortcut completed during initiation.
		if resp.Message != "" {
			fmt.Fprintln(out, resp.Message)
		}
		fmt.Fprintln(out)
		fmt.Fprintln(out, loginSuccessMessage(resp.Provider))
		return nil
	case "pending":
	default:
		return fmt.Errorf("unexpected login status %q", resp.Status)
	}

	fmt.Fprintln(out, loginStartMessage(provider))
	if resp.UserCode != "" {
		fmt.Fprintf(out, "Your code: %s\n", resp.UserCode)
	}
	fmt.Fprintf(out, "Open this URL and enter the code: %s\n", resp.URL)
	if err := openURL(resp.URL); err != nil {
		fmt.Fprintf(out, "Please open this URL to authenticate:\n  %s\n", resp.URL)
	}
	fmt.Fprintln(out, "Waiting for authorization...")

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = c.LoginCancel(context.Background(), workspaceID, provider)
			return ctx.Err()
		case <-ticker.C:
		}
		st, err := c.LoginStatus(ctx, workspaceID, provider)
		if err != nil {
			if ctx.Err() != nil {
				_ = c.LoginCancel(context.Background(), workspaceID, provider)
				return ctx.Err()
			}
			return err
		}
		switch st.Status {
		case "pending":
			continue
		case "cancelled":
			// The server settled the flow cancelled (another
			// client cancelled, the finisher was abandoned, or
			// the entry was cancelled by teardown): mirror the
			// Go TUI cancel outcome.
			return errors.New("authentication canceled")
		case "complete":
			fmt.Fprintln(out, "Exchanging token...")
			fmt.Fprintln(out)
			fmt.Fprintln(out, loginSuccessMessage(resp.Provider))
			return nil
		case "failed":
			if resp.Provider == "copilot" && st.Error == "github copilot not available" {
				fmt.Println()
				fmt.Println("GitHub Copilot is unavailable for this account. To signup, go to the following page:")
				fmt.Println()
				lipgloss.Println(lipgloss.NewStyle().Hyperlink(copilot.SignupURL, "id=copilot-signup").Render(copilot.SignupURL))
				fmt.Println()
				fmt.Println("You may be able to request free access if eligible. For more information, see:")
				fmt.Println()
				lipgloss.Println(lipgloss.NewStyle().Hyperlink(copilot.FreeURL, "id=copilot-free").Render(copilot.FreeURL))
			}
			return errors.New(st.Error)
		default:
			return fmt.Errorf("unexpected login status %q", st.Status)
		}
	}
}
