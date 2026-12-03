// Command openetl is the CLI.
package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"

	"connectrpc.com/connect"
	"go.yaml.in/yaml/v3"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	"github.com/openetl-io/openetl/gen/openetl/api/v1/apiv1connect"
	"github.com/openetl-io/openetl/internal/auth"
	"github.com/openetl-io/openetl/internal/pkgref"
	"github.com/openetl-io/openetl/internal/platform/resources"
	"github.com/openetl-io/openetl/internal/platform/telemetry"
)

const usage = `usage: openetl <command> [flags]

Commands:
  apply -f FILE   create or update the connector versions, connector
                  sources, sources, destinations, dbt projects, Spark and
                  Flink clusters, pipelines and webhooks in FILE, then
                  check what changed on a runner, which only warns: a
                  preflight of each pipeline it changed, and a check of
                  each other source and destination; --no-check skips that
  plan -f FILE    show what apply would change, and how each pipeline
                  would sync
  pause NAME      stop a pipeline's scheduled syncs; --stream STREAM
                  stops only that stream, which syncs skip
  resume NAME     start a pipeline's scheduled syncs again; --stream
                  STREAM resumes a stream paused on its own
  overrides NAME  list the streams paused on their own, and what heal
                  changed in how a pipeline runs
  overrides remove NAME FIELD
                  give the spec back its say in a field heal overrides
  sync NAME       start a sync of a pipeline now
  reset [--stream STREAM]... NAME
                  read a pipeline's streams again from the start on its
                  next sync or run: every stream, or each --stream
  rewind --yes NAME
                  let a pipeline whose latest checkpoint can't be read
                  restart from the one before it, delivering the latest
                  epoch again
  rescale --size SIZE NAME
                  size a pipeline's jobs until its next version, which
                  restarts a running job at a checkpoint; auto gives the
                  spec back its say
  syncs NAME      list a pipeline's syncs, newest first
  versions NAME   list a pipeline's versions, newest first
  logs NAME       print a sync's log; -f follows a running one
  check source|destination NAME
                  check that a source's or destination's connection works
  preflight NAME  check that a pipeline would run: both connections, then
                  both connectors for the streams it reads and writes,
                  then print its plan
  discover NAME   list a source's streams and columns
  connector COMMAND
                  package, publish, validate and apply connector versions,
                  and run and test a connector on its own; openetl
                  connector lists the commands
  secret set|list|delete
                  store the secrets that configs name
  principal create|list|delete|disable|enable|grant|revoke|password-link|sign-out
                  manage users and service accounts, their roles, and users'
                  passwords and sessions
  whoami          show who the API key is, and what it may do
  key create|list|delete
                  manage principals' API keys
  dataplane list|token
                  list data planes, and manage their runner tokens
  audit list      list who changed what, and who read secrets
  webhook list|deliveries|test|disable|enable|delete
                  manage the webhooks platform events go to
  incident list|get|resolve
                  see what's wrong with pipelines, and what heal did
  holds NAME      list the columns and cells a pipeline holds back
  holds release|discard NAME STREAM COLUMN
                  patch a hold's values in, or drop them; release
                  --new-version patches them into COLUMN__v2
  quarantine NAME list the files of rows a pipeline quarantined, newest
                  first, and their rows by cause
  quarantine show NAME PATH
                  print a quarantine file's first lines, which a runner reads
  version         print the CLI's version

Commands send the API key in OPENETL_API_KEY, or in --api-key-file
(.openetl/admin.key by default, where openetld writes the owner's key).

Run openetl <command> -h for its flags.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:], os.Stdout)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "openetl:", errorText(err))
		os.Exit(exitStatus(err))
	}
}

// errorText is err as the CLI prints it: an API error's ends with its
// reason, such as (RESOURCE_IN_USE).
func errorText(err error) string {
	if ce, ok := errors.AsType[*connect.Error](err); ok {
		for _, d := range ce.Details() {
			v, derr := d.Value()
			if info, ok := v.(*errdetails.ErrorInfo); derr == nil && ok && info.GetDomain() == "openetl.io" && info.GetReason() != "" {
				return err.Error() + " (" + info.GetReason() + ")"
			}
		}
	}
	return err.Error()
}

type files []string

func (f *files) String() string     { return strings.Join(*f, ",") }
func (f *files) Set(v string) error { *f = append(*f, v); return nil }

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		return errors.New("no command")
	}
	switch args[0] {
	case "version":
		_, err := fmt.Fprintln(out, telemetry.Version())
		return err
	case "apply":
		return runApplyDocuments(ctx, "openetl apply", args[1:], out, applyAll)
	case "plan":
		return runApplyDocuments(ctx, "openetl plan", args[1:], out, planAll)
	case "connector":
		return runConnector(ctx, args[1:], out)
	case "secret":
		return runSecret(ctx, args[1:], out)
	case "principal":
		return runPrincipal(ctx, args[1:], out)
	case "whoami":
		return runWhoami(ctx, args[1:], out)
	case "key":
		return runKey(ctx, args[1:], out)
	case "dataplane":
		return runDataPlane(ctx, args[1:], out)
	case "audit":
		return runAudit(ctx, args[1:], out)
	case "webhook":
		return runWebhook(ctx, args[1:], out)
	case "incident":
		return runIncident(ctx, args[1:], out)
	case "holds":
		return runHolds(ctx, args[1:], out)
	case "quarantine":
		return runQuarantine(ctx, args[1:], out)
	case "pause", "resume", "sync":
		return runPipeline(ctx, args[0], args[1:], out)
	case "reset":
		return runReset(ctx, args[1:], out)
	case "rewind":
		return runRewind(ctx, args[1:], out)
	case "rescale":
		return runRescale(ctx, args[1:], out)
	case "overrides":
		return runOverrides(ctx, args[1:], out)
	case "syncs":
		return runSyncs(ctx, args[1:], out)
	case "versions":
		return runVersions(ctx, args[1:], out)
	case "logs":
		return runLogs(ctx, args[1:], out)
	case "check":
		return checkStatus(runCheck(ctx, args[1:], out))
	case "preflight":
		return checkStatus(runPreflight(ctx, args[1:], out))
	case "discover":
		return runDiscover(ctx, args[1:], out)
	}
	fmt.Fprint(os.Stderr, usage)
	return fmt.Errorf("unknown command %q", args[0])
}

// api is the flags that reach the API.
type api struct{ url, keyFile *string }

func apiFlags(fs *flag.FlagSet) *api {
	return &api{
		url:     fs.String("api-url", cmp.Or(os.Getenv("OPENETL_API_URL"), "http://localhost:8080"), "API URL (env OPENETL_API_URL)"),
		keyFile: fs.String("api-key-file", cmp.Or(os.Getenv("OPENETL_API_KEY_FILE"), ".openetl/admin.key"), "a file holding the API key, unless OPENETL_API_KEY holds it (env OPENETL_API_KEY_FILE)"),
	}
}

// client makes a service's client, which sends the API key.
func client[T any](a *api, newClient func(connect.HTTPClient, string, ...connect.ClientOption) T) (T, error) {
	key := os.Getenv("OPENETL_API_KEY")
	if key == "" {
		var err error
		if key, err = auth.ReadKeyFile(*a.keyFile); err != nil {
			var zero T
			return zero, fmt.Errorf("no API key: set OPENETL_API_KEY, or --api-key-file: %w", err)
		}
	}
	return newClient(http.DefaultClient, *a.url, auth.WithBearer(key)), nil
}

// listPageSize is the page size of lists the CLI reads whole: the most the
// API gives.
const listPageSize = 500

// allPages reads every page of a list: page reads the one token names, ""
// for the first, and returns its items and the next page's token.
func allPages[T any](page func(token string) ([]T, string, error)) ([]T, error) {
	var all []T
	token := ""
	for {
		items, next, err := page(token)
		if err != nil {
			return nil, err
		}
		all = append(all, items...)
		if next == "" {
			return all, nil
		}
		token = next
	}
}

type applyMode int

const (
	applyAll applyMode = iota
	applyConnectors
	planAll
)

// runApplyDocuments applies or plans the documents in -f's files.
func runApplyDocuments(ctx context.Context, cmd string, args []string, out io.Writer, mode applyMode) error {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	var paths files
	fs.Var(&paths, "f", "a YAML or JSON file, or - for stdin; repeatable")
	conn := apiFlags(fs)
	workspace := fs.String("workspace", "", "workspace for documents that name none (default: default)")
	dryRun := new(bool)
	if mode != planAll {
		dryRun = fs.Bool("dry-run", false, "validate without changing anything")
	}
	noCheck := new(bool)
	if mode == applyAll {
		noCheck = fs.Bool("no-check", false, "don't ask a runner to check what changed, after applying it")
	}
	var transfer files
	if mode == applyConnectors {
		fs.Var(&transfer, "transfer", "a connector package whose versions may come from another repository than its earlier ones; repeatable")
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	var refs []string
	if mode == applyConnectors {
		refs = fs.Args()
		for _, r := range refs {
			if !pkgref.Is(r) {
				return fmt.Errorf("%q isn't a reference: oci://REGISTRY/REPOSITORY[:VERSION] or github.com/OWNER/REPO[/PACKAGE][@VERSION]", r)
			}
		}
		if len(paths) == 0 && len(refs) == 0 {
			return errors.New("connector apply takes -f FILE, or references such as oci://ghcr.io/openetl-io/openetl-connectors/postgres")
		}
	} else if len(paths) == 0 || fs.NArg() > 0 {
		return fmt.Errorf("%s takes one or more -f FILE, and no arguments", strings.TrimPrefix(cmd, "openetl "))
	}
	req := &apiv1.ApplyRequest{ValidateOnly: *dryRun || mode == planAll, Client: "cli", Transfer: transfer}
	for _, r := range refs {
		req.Documents = append(req.Documents, &apiv1.Document{Reference: r})
	}
	if *workspace != "" {
		req.Workspace = "workspaces/" + *workspace
	}
	for _, p := range paths {
		docs, err := readDocuments(p)
		if err != nil {
			return err
		}
		base := filepath.Dir(p)
		if p == "-" {
			base = "."
		}
		for _, d := range docs {
			if mode == applyConnectors {
				if err := onlyConnectorVersions(d.GetContent(), d.GetOrigin()); err != nil {
					return err
				}
			}
			if err := bundleDbtProject(d, base); err != nil {
				return err
			}
			if err := inlineSQL(d, base); err != nil {
				return err
			}
		}
		req.Documents = append(req.Documents, docs...)
	}
	c, err := client(conn, apiv1connect.NewApplyServiceClient)
	if err != nil {
		return err
	}
	res, err := c.Apply(ctx, connect.NewRequest(req))
	if err != nil {
		return err
	}
	verb := func(r *apiv1.AppliedResource) string {
		action := strings.ToLower(strings.TrimPrefix(r.GetAction().String(), "APPLY_ACTION_"))
		if req.GetValidateOnly() {
			action = "would be " + action
		}
		return action
	}
	for i, r := range res.Msg.GetResources() {
		fmt.Fprintf(out, "%s %s (%s)", verb(r), r.GetName(), versionText(r.GetVersion()))
		// Resources are in the documents' order, which starts with refs.
		if i < len(refs) && pkgref.Unversioned(refs[i]) {
			fmt.Fprintf(out, ", the newest version of %s", refs[i])
		}
		fmt.Fprintln(out)
	}
	for _, r := range res.Msg.GetDependents() {
		fmt.Fprintf(out, "%s %s (%s), which uses what changed\n", verb(r), r.GetName(), versionText(r.GetVersion()))
	}
	if mode == planAll {
		return printPlans(out, res.Msg)
	}
	printWarnings(out, res.Msg)
	if mode == applyAll && !*dryRun && !*noCheck {
		checkApplied(ctx, conn, res.Msg, out)
	}
	return nil
}

// A dry run gives no version to a pipeline that uses a source or destination
// the apply creates.
func versionText(v string) string {
	if v == "" {
		return "version known after apply"
	}
	return fmt.Sprintf("version %.12s", v)
}

// printWarnings prints the plan warnings of each pipeline the apply created
// or changed.
func printWarnings(out io.Writer, res *apiv1.ApplyResponse) {
	changed := changedPipelines(res)
	for _, p := range res.GetPlans() {
		if changed[p.GetPipeline()] && len(p.GetWarnings()) > 0 {
			fmt.Fprintf(out, "\nwarnings for %s:\n", printable(p.GetPipeline()))
			for _, w := range p.GetWarnings() {
				fmt.Fprintf(out, "  %s\n", printable(warningText(w)))
			}
		}
	}
}

func warningText(w *apiv1.PlanWarning) string {
	if w.GetStream() == "" {
		return w.GetMessage()
	}
	return w.GetStream() + ": " + w.GetMessage()
}

func changedPipelines(res *apiv1.ApplyResponse) map[string]bool {
	changed := map[string]bool{}
	for _, r := range slices.Concat(res.GetResources(), res.GetDependents()) {
		changed[r.GetName()] = r.GetAction() != apiv1.ApplyAction_APPLY_ACTION_UNCHANGED
	}
	return changed
}

// sizeText is a job's size, by its preset's name if it has one.
func sizeText(s *apiv1.JobSize) string {
	amounts := resources.Size{CPU: s.GetCpuMillis(), Memory: s.GetMemoryBytes()}.String()
	if s.GetPreset() != "" {
		return s.GetPreset() + " (" + amounts + ")"
	}
	return amounts
}

// reasonText says what set a job's size.
func reasonText(r apiv1.JobSizeReason) string {
	switch r {
	case apiv1.JobSizeReason_JOB_SIZE_REASON_SPEC:
		return "from spec.resources"
	case apiv1.JobSizeReason_JOB_SIZE_REASON_HINT:
		return "from its connectors' hints"
	case apiv1.JobSizeReason_JOB_SIZE_REASON_HISTORY:
		return "from its recent peaks"
	case apiv1.JobSizeReason_JOB_SIZE_REASON_OUT_OF_MEMORY:
		return "after an attempt ran out of memory"
	case apiv1.JobSizeReason_JOB_SIZE_REASON_LARGEST_RUNNER:
		return "the most a runner can take"
	case apiv1.JobSizeReason_JOB_SIZE_REASON_RESCALE:
		return "rescaled through the API"
	case apiv1.JobSizeReason_JOB_SIZE_REASON_AUTOSCALER:
		return "the lanes its job loop chose"
	case apiv1.JobSizeReason_JOB_SIZE_REASON_FINISH_WITHIN:
		return "the lanes to finish within resources.finishWithin"
	}
	return "the default"
}

// printPlans prints each pipeline's plan, and fails if one the apply would
// create or change has problems.
func printPlans(out io.Writer, res *apiv1.ApplyResponse) error {
	changed := changedPipelines(res)
	failed := false
	for _, p := range res.GetPlans() {
		printPlan(out, p)
		failed = failed || changed[p.GetPipeline()] && len(p.GetProblems()) > 0
	}
	if failed {
		return errors.New("the plan has problems, so apply would refuse it")
	}
	return nil
}

// printPlan prints a pipeline's plan, its text made printable: a
// connector's discover names the streams and columns in it.
func printPlan(out io.Writer, p *apiv1.PipelinePlan) {
	p = printableCopy(p)
	fmt.Fprintf(out, "\n%s (%s)\n", p.GetPipeline(), versionText(p.GetVersion()))
	if len(p.GetChanges()) > 0 {
		fmt.Fprintln(out, "  changes:")
		for _, c := range p.GetChanges() {
			fmt.Fprintf(out, "    %s: %s -> %s\n", c.GetField(), cmp.Or(c.GetBefore(), "(unset)"), cmp.Or(c.GetAfter(), "(unset)"))
		}
	}
	if j := p.GetJob(); j != nil {
		fmt.Fprintf(out, "  job size: %s, %s, in pool %s\n", sizeText(j.GetSize()), reasonText(j.GetReason()), j.GetPool())
		if w := j.GetWorkers(); w > 0 {
			fmt.Fprintf(out, "  workers: %d, each of the job's size, and their coordinator\n", w)
		}
	}
	if t := p.GetTransform(); t != nil {
		printTransform(out, t)
	}
	if len(p.GetStreams()) > 0 {
		fmt.Fprintln(out, "  streams:")
		tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
		for _, st := range p.GetStreams() {
			reason := st.GetReason()
			if st.GetTypeChanges() == apiv1.TypeChanges_TYPE_CHANGES_ALLOW {
				reason += "; columns' types change in place"
			}
			if st.GetPaused() {
				reason += "; paused, so syncs skip it"
			}
			name := st.GetName()
			if t := st.GetTable(); t != "" {
				name += " -> " + t
			}
			fmt.Fprintf(tw, "    %s\t%s\t%s\t%s\n", name, strings.ToLower(strings.TrimPrefix(st.GetWrite().String(), "WRITE_MODE_")),
				strings.ToLower(strings.TrimPrefix(st.GetLevel().String(), "DELIVERY_LEVEL_")), reason)
		}
		_ = tw.Flush()
		printPaths(out, p.GetStreams())
	}
	if len(p.GetOverrides()) > 0 {
		fmt.Fprintln(out, "  heal's overrides:")
		for _, o := range p.GetOverrides() {
			fmt.Fprintf(out, "    %s\n", overrideText(o))
		}
	}
	var warnings []string
	for _, w := range p.GetWarnings() {
		warnings = append(warnings, warningText(w))
	}
	for _, list := range []struct {
		title string
		items []string
	}{{"problems", p.GetProblems()}, {"warnings", warnings}, {"notes", p.GetNotes()}} {
		if len(list.items) > 0 {
			fmt.Fprintf(out, "  %s:\n", list.title)
			for _, item := range list.items {
				fmt.Fprintf(out, "    %s\n", item)
			}
		}
	}
}

// printPaths prints each stream's way to the destination: how its source
// spreads its rows over lanes, then each operator with what it needs, where
// rows are exchanged, and the partitioning where it changes.
func printPaths(out io.Writer, streams []*apiv1.StreamPlan) {
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	headed := false
	for _, st := range streams {
		if len(st.GetOperators()) == 0 {
			continue
		}
		if !headed {
			fmt.Fprintln(out, "  partitioning:")
			headed = true
		}
		prev := partitioningText(st.GetPartitioning())
		steps := []string{prev}
		for _, op := range st.GetOperators() {
			edge := partitioningText(op.GetPartitioning())
			switch {
			case op.GetExchange():
				steps = append(steps, "exchange by key group on "+strings.Join(op.GetNeeds(), ", "))
			case edge != prev:
				steps = append(steps, edge)
			}
			prev = edge
			name := "writer"
			if op.GetKind() == apiv1.PlanOperatorKind_PLAN_OPERATOR_KIND_STATEMENT {
				name = fmt.Sprintf("statement %d:%d", op.GetLine(), op.GetColumn())
			}
			if len(op.GetNeeds()) > 0 {
				name += ", needs " + strings.Join(op.GetNeeds(), ", ")
			}
			steps = append(steps, name)
		}
		fmt.Fprintf(tw, "    %s\t%s\n", st.GetName(), strings.Join(steps, " -> "))
	}
	_ = tw.Flush()
}

func partitioningText(p *apiv1.Partitioning) string {
	cols := strings.Join(p.GetColumns(), ", ")
	switch p.GetKind() {
	case apiv1.PartitioningKind_PARTITIONING_KIND_SPLITS:
		return "split by " + cols
	case apiv1.PartitioningKind_PARTITIONING_KIND_KEY_GROUP:
		return "by key group on " + cols
	case apiv1.PartitioningKind_PARTITIONING_KIND_ONE_LANE:
		return "on one lane"
	}
	return "unpartitioned"
}

// printTransform prints a SQL transform's plan: a line per statement, then
// its views, its outputs' columns, and which of the source's streams reach
// the destination as they are.
func printTransform(out io.Writer, t *apiv1.TransformPlan) {
	fmt.Fprintln(out, "  transform.sql:")
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	for _, st := range t.GetStatements() {
		key := "no key, so append only"
		if len(st.GetPrimaryKey()) > 0 {
			key = "key " + strings.Join(st.GetPrimaryKey(), ", ")
		}
		exchange := "no exchange"
		if len(st.GetExchange()) > 0 {
			exchange = "exchange by " + strings.Join(st.GetExchange(), ", ")
		}
		reads := "reads " + strings.Join(st.GetInputs(), ", ")
		if len(st.GetViews()) > 0 {
			reads += " through view " + strings.Join(st.GetViews(), ", ")
		}
		if st.GetReplaces() {
			reads += "; replaces stream " + st.GetOutput()
		}
		if st.GetOperator() != "" {
			reads += "; keeps state as operator " + st.GetOperator()
		}
		fmt.Fprintf(tw, "    %d:%d\tINSERT INTO %s\t%s\t%s\t%s\t%s\n", st.GetLine(), st.GetColumn(), st.GetOutput(), st.GetClass(), key, exchange, reads)
	}
	_ = tw.Flush()
	for _, v := range t.GetViews() {
		fmt.Fprintf(out, "    view %s, at %d:%d, reads %s\n", v.GetName(), v.GetLine(), v.GetColumn(), strings.Join(v.GetInputs(), ", "))
	}
	for _, st := range t.GetStatements() {
		cols := make([]string, 0, len(st.GetColumns()))
		for _, c := range st.GetColumns() {
			col := c.GetName() + " " + c.GetType()
			if !c.GetNullable() {
				col += " not null"
			}
			cols = append(cols, col)
		}
		fmt.Fprintf(out, "    output %s: %s\n", st.GetOutput(), strings.Join(cols, ", "))
	}
	if len(t.GetPassedThrough()) > 0 {
		fmt.Fprintf(out, "    passed through: %s\n", strings.Join(t.GetPassedThrough(), ", "))
	}
	var dropped []string
	for _, name := range t.GetWithheld() {
		if !slices.ContainsFunc(t.GetStatements(), func(st *apiv1.StatementPlan) bool { return st.GetReplaces() && st.GetOutput() == name }) {
			dropped = append(dropped, name)
		}
	}
	if len(dropped) > 0 {
		fmt.Fprintf(out, "    not delivered, as passthrough is none: %s\n", strings.Join(dropped, ", "))
	}
	printOperators(out, t.GetOperators())
}

// printOperators prints a SQL transform's stateful operators: what each
// keeps, and what it is against the pipeline's current version.
func printOperators(out io.Writer, ops []*apiv1.OperatorPlan) {
	if len(ops) == 0 {
		return
	}
	fmt.Fprintln(out, "  state:")
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	for _, op := range ops {
		at := "-"
		if op.GetLine() > 0 {
			at = fmt.Sprintf("%d:%d", op.GetLine(), op.GetColumn())
		}
		change := strings.ToLower(strings.TrimPrefix(op.GetChange().String(), "OPERATOR_CHANGE_"))
		if op.GetChange() == apiv1.OperatorChange_OPERATOR_CHANGE_UNSPECIFIED {
			change = "unknown"
		}
		fmt.Fprintf(tw, "    %s\t%s\t%s\t%s\t%s\n", at, cmp.Or(op.GetOutput(), "-"), op.GetId(), change, operatorText(op))
	}
	_ = tw.Flush()
}

// dedupeText is what a dedupe keeps and guarantees.
func dedupeText(op *apiv1.OperatorPlan) string {
	what := "dedupe " + op.GetKeep() + " by " + op.GetEventTime()
	if len(op.GetKeys()) > 0 {
		what += " on " + strings.Join(op.GetKeys(), ", ")
	}
	switch {
	case op.GetKeep() == "latest":
		return what + "; keeps each key's latest row's time, and writes it as an upsert: exactly_once, and its state grows with the number of keys"
	case op.GetGuarantee() == "":
		return what + "; its stream sets no dedupe.retention"
	case op.GetRetention() != nil:
		r := op.GetRetention().AsDuration().String()
		return what + "; remembers a key " + r + " of event time from its first row: exactly_once_within " + r + " of event time"
	}
	return what + "; remembers every key: exactly_once, and its state grows with the number of keys"
}

func operatorText(op *apiv1.OperatorPlan) string {
	var what string
	if op.GetKeep() != "" {
		what = dedupeText(op)
	} else if op.GetClass() == "over" {
		what = "over by " + op.GetEventTime()
		if len(op.GetKeys()) > 0 {
			what += " on " + strings.Join(op.GetKeys(), ", ")
		}
		what += ": " + strings.Join(op.GetAggregates(), ", ") + "; keeps each key's frame, and its rows until the watermark passes them"
	}
	if op.GetWindow() != "" {
		what = op.GetWindow() + " " + op.GetSize().AsDuration().String()
		if s := op.GetSlide(); s != nil {
			what += " every " + s.AsDuration().String()
		}
		what += " by " + op.GetEventTime()
		if len(op.GetKeys()) > 0 {
			what += " on " + strings.Join(op.GetKeys(), ", ")
		}
		what += ": " + strings.Join(op.GetAggregates(), ", ")
		what += fmt.Sprintf("; keeps a window's state %s of event time (lateness %s)", op.GetRetention().AsDuration(), op.GetLateness().AsDuration())
	}
	start := "starts empty"
	if op.GetEarlier() {
		start = "an earlier version's, so it restores that state if the checkpoint still holds it, or starts empty"
	}
	var then string
	switch op.GetChange() {
	case apiv1.OperatorChange_OPERATOR_CHANGE_NEW:
		then = start
	case apiv1.OperatorChange_OPERATOR_CHANGE_CHANGED:
		then = start + ", in place of " + op.GetReplaces()
	case apiv1.OperatorChange_OPERATOR_CHANGE_DROPPED:
		then = "its state is dropped"
	}
	if len(op.GetBackfill()) > 0 {
		then += "; a backfill reads again " + strings.Join(op.GetBackfill(), ", ")
	}
	if op.Held != nil {
		held := "the last checkpoint holds its state"
		if !op.GetHeld() {
			held = "the last checkpoint holds none of its state"
		}
		then = strings.TrimPrefix(then+"; "+held, "; ")
	}
	switch {
	case what == "":
		return then
	case then == "":
		return what
	}
	return what + "; " + then
}

func runPipeline(ctx context.Context, cmd string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("openetl "+cmd, flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "usage: openetl %s [flags] NAME\n", cmd)
		fs.PrintDefaults()
	}
	conn := apiFlags(fs)
	workspace := fs.String("workspace", "default", "the pipeline's workspace")
	var stream *string
	if cmd != "sync" {
		stream = fs.String("stream", "", "only this stream, which syncs skip while it's paused; not one read with cdc or by a transform")
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("%s takes one pipeline name, after its flags", cmd)
	}
	name := "workspaces/" + *workspace + "/pipelines/" + fs.Arg(0)
	c, err := client(conn, apiv1connect.NewPipelineServiceClient)
	if err != nil {
		return err
	}
	var done string
	switch cmd {
	case "pause":
		_, err = c.PausePipeline(ctx, connect.NewRequest(&apiv1.PausePipelineRequest{Name: name, Stream: *stream}))
		done = "paused"
	case "resume":
		_, err = c.ResumePipeline(ctx, connect.NewRequest(&apiv1.ResumePipelineRequest{Name: name, Stream: *stream}))
		done = "resumed"
	default:
		_, err = c.SyncPipeline(ctx, connect.NewRequest(&apiv1.SyncPipelineRequest{Name: name}))
		done = "started a sync of"
	}
	if err != nil {
		return err
	}
	if stream != nil && *stream != "" {
		fmt.Fprintf(out, "%s stream %s of %s\n", done, *stream, name)
		return nil
	}
	fmt.Fprintln(out, done, name)
	return nil
}

func runRescale(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("openetl rescale", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "usage: openetl rescale --size SIZE [flags] NAME")
		fs.PrintDefaults()
	}
	conn := apiFlags(fs)
	workspace := fs.String("workspace", "default", "the pipeline's workspace")
	size := fs.String("size", "", "xs, s, m, l, xl, CPU,MEMORY such as 3,6Gi, or auto for the spec's")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("rescale takes one pipeline name, after its flags")
	}
	req := &apiv1.RescalePipelineRequest{Name: "workspaces/" + *workspace + "/pipelines/" + fs.Arg(0)}
	switch _, preset := resources.Preset(*size); {
	case *size == "":
		return errors.New("rescale needs --size")
	case *size == "auto":
	case preset:
		req.Size = &apiv1.JobSize{Preset: *size}
	default:
		s, err := resources.Parse(*size)
		if err != nil {
			return fmt.Errorf("--size: %w", err)
		}
		req.Size = &apiv1.JobSize{CpuMillis: s.CPU, MemoryBytes: s.Memory}
	}
	c, err := client(conn, apiv1connect.NewPipelineServiceClient)
	if err != nil {
		return err
	}
	if _, err := c.RescalePipeline(ctx, connect.NewRequest(req)); err != nil {
		return err
	}
	if req.Size == nil {
		fmt.Fprintln(out, "gave the spec back its say in the size of", req.GetName())
		return nil
	}
	fmt.Fprintf(out, "rescaled %s to %s until its next version\n", req.GetName(), *size)
	return nil
}

func connectorFlags(cmd, usage string) (fs *flag.FlagSet, conn *api, workspace, dataPlane *string) {
	fs = flag.NewFlagSet("openetl "+cmd, flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "usage: openetl %s [flags] %s\n", cmd, usage)
		fs.PrintDefaults()
	}
	conn = apiFlags(fs)
	workspace = fs.String("workspace", "default", "the connector's workspace")
	dataPlane = fs.String("data-plane", "", "the data plane whose runner runs it (default: the server's)")
	return fs, conn, workspace, dataPlane
}

func runCheck(ctx context.Context, args []string, out io.Writer) error {
	fs, conn, workspace, dataPlane := connectorFlags("check", "source|destination NAME")
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "usage: openetl check [flags] source|destination NAME")
		fmt.Fprint(fs.Output(), "\nChecks that a source's or destination's connection works, on a runner, and\n"+
			"prints what its connector checked, item by item. openetl preflight NAME checks\n"+
			"a pipeline.\n"+exitStatusUsage+"\n")
		fs.PrintDefaults()
	}
	format := formatFlag(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	kind := fs.Arg(0)
	if err := checkFormat(*format); err != nil {
		return err
	}
	if fs.NArg() != 2 || (kind != "source" && kind != "destination") {
		return errors.New("check takes source or destination, then a name, after its flags")
	}
	name := "workspaces/" + *workspace + "/" + kind + "s/" + fs.Arg(1)
	var res *apiv1.CheckResult
	if kind == "source" {
		c, err := client(conn, apiv1connect.NewSourceServiceClient)
		if err != nil {
			return err
		}
		r, err := c.CheckSource(ctx, connect.NewRequest(&apiv1.CheckSourceRequest{Name: name, DataPlane: *dataPlane}))
		if err != nil {
			return err
		}
		res = r.Msg.GetResult()
	} else {
		c, err := client(conn, apiv1connect.NewDestinationServiceClient)
		if err != nil {
			return err
		}
		r, err := c.CheckDestination(ctx, connect.NewRequest(&apiv1.CheckDestinationRequest{Name: name, DataPlane: *dataPlane}))
		if err != nil {
			return err
		}
		res = r.Msg.GetResult()
	}
	if res == nil {
		return errNoResult
	}
	items := apiCheckItems(res.GetItems())
	why, failed := resultFailure(res, items)
	if *format == formatJSON {
		if err := printJSON(out, res); err != nil {
			return err
		}
	} else {
		printCheckResult(out, name, res.GetVersion(), why, failed, items)
	}
	if failed {
		return checkFailed("%s failed its check: %s", name, why)
	}
	return nil
}

// printCheckResult prints a check's line, "NAME passed its check" or
// failed, and its items under it. A check that failed without an item that
// failed has why on its line.
func printCheckResult(out io.Writer, name, version, why string, failed bool, items []checkItem) {
	line := name + " passed its check"
	if failed {
		line = name + " failed its check"
	}
	if version != "" {
		line += fmt.Sprintf(" (version %.12s)", printable(version))
	}
	if failed && !anyFailing(items) {
		line += ": " + why
	}
	fmt.Fprintln(out, line)
	printCheckItems(out, "  ", items)
}

func runDiscover(ctx context.Context, args []string, out io.Writer) error {
	fs, conn, workspace, dataPlane := connectorFlags("discover", "NAME")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("discover takes one source name, after its flags")
	}
	name := "workspaces/" + *workspace + "/sources/" + fs.Arg(0)
	c, err := client(conn, apiv1connect.NewSourceServiceClient)
	if err != nil {
		return err
	}
	r, err := c.DiscoverSource(ctx, connect.NewRequest(&apiv1.DiscoverSourceRequest{Name: name, DataPlane: *dataPlane}))
	if err != nil {
		return err
	}
	for _, s := range r.Msg.GetCatalog().GetStreams() {
		notes := []string{strings.ToLower(strings.TrimPrefix(s.GetReplay().String(), "REPLAY_"))}
		if pk := s.GetPrimaryKey(); len(pk) > 0 {
			notes = append(notes, "key "+strings.Join(pk, ", "))
		}
		if c := s.GetCursorField(); c != "" {
			notes = append(notes, "cursor "+c)
		}
		fmt.Fprintf(out, "%s (%s)\n", s.GetName(), strings.Join(notes, "; "))
		if len(s.GetColumns()) == 0 {
			fmt.Fprintln(out, "  columns are inferred from the records")
			continue
		}
		tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
		for _, c := range s.GetColumns() {
			null := ""
			if c.GetNullable() {
				null = "nullable"
			}
			fmt.Fprintf(tw, "  %s\t%s\t%s\n", c.GetName(), c.GetType(), null)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	return nil
}

// readDocuments splits a file on ---, skipping empty documents.
func readDocuments(path string) ([]*apiv1.Document, error) {
	var data []byte
	var err error
	if path == "-" {
		data, err = io.ReadAll(os.Stdin)
	} else {
		data, err = os.ReadFile(filepath.Clean(path))
	}
	if err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var docs []*apiv1.Document
	for i := 1; ; i++ {
		var n yaml.Node
		err := dec.Decode(&n)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("%s#%d: %w", path, i, err)
		}
		if len(n.Content) == 0 || (n.Content[0].Kind == yaml.ScalarNode && n.Content[0].Tag == "!!null") {
			continue
		}
		b, err := yaml.Marshal(&n)
		if err != nil {
			return nil, err
		}
		docs = append(docs, &apiv1.Document{Origin: fmt.Sprintf("%s#%d", path, i), Content: b})
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("%s has no documents", path)
	}
	return docs, nil
}
