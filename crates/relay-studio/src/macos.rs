use std::{
    cell::{OnceCell, RefCell},
    collections::HashMap,
};

use objc2::{
    DefinedClass, MainThreadOnly, define_class, msg_send, rc::Retained, runtime::ProtocolObject,
    sel,
};
use objc2_app_kit::{
    NSAlert, NSAlertSecondButtonReturn, NSApplication, NSApplicationActivationPolicy,
    NSApplicationDelegate, NSAutoresizingMaskOptions, NSBackingStoreType, NSBezelStyle,
    NSBorderType, NSBox, NSBoxType, NSButton, NSColor, NSFont, NSMenu, NSMenuItem, NSPasteboard,
    NSPasteboardTypeString, NSScrollView, NSSecureTextField, NSTextField, NSTextView, NSView,
    NSWindow, NSWindowStyleMask,
};
use objc2_foundation::{
    MainThreadMarker, NSNotification, NSObject, NSObjectProtocol, NSPoint, NSRect, NSSize,
    NSString, NSTimer,
};
use serde_json::{Value, json};
use zeroize::Zeroizing;

use crate::backend::{Command, MemoryView, NewConnection, Reply, Worker};

const WIDTH: f64 = 1120.0;
const HEIGHT: f64 = 760.0;
const SIDEBAR: f64 = 204.0;
const LEFT: f64 = SIDEBAR + 36.0;
const CONTENT: f64 = WIDTH - LEFT - 36.0;
const TOP: NSAutoresizingMaskOptions = NSAutoresizingMaskOptions::ViewMinYMargin;
const WIDE: NSAutoresizingMaskOptions = NSAutoresizingMaskOptions::ViewWidthSizable;
const FILL: NSAutoresizingMaskOptions = NSAutoresizingMaskOptions::ViewHeightSizable;

pub(crate) fn run() -> Result<(), Box<dyn std::error::Error>> {
    let main = MainThreadMarker::new().ok_or("Studio must run on the macOS main thread.")?;
    let app = NSApplication::sharedApplication(main);
    app.setActivationPolicy(NSApplicationActivationPolicy::Regular);
    let delegate = Delegate::new(main, Worker::new()?);
    app.setDelegate(Some(ProtocolObject::from_ref(&*delegate)));
    app.setMainMenu(Some(&menu(main)));
    app.run();
    app.setDelegate(None);
    Ok(())
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Page {
    Connection,
    Overview,
    Documents,
    Memory,
    Tools,
    Credentials,
    Archives,
}

impl Page {
    const ALL: [Self; 7] = [
        Self::Connection,
        Self::Overview,
        Self::Documents,
        Self::Memory,
        Self::Tools,
        Self::Credentials,
        Self::Archives,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::Connection => "Connection",
            Self::Overview => "Overview",
            Self::Documents => "Documents",
            Self::Memory => "Memory",
            Self::Tools => "Tool inspector",
            Self::Credentials => "Agent credentials",
            Self::Archives => "Backups",
        }
    }

    fn description(self) -> &'static str {
        match self {
            Self::Connection => "Connect a scoped agent token, a local operator key, or both.",
            Self::Overview => {
                "Check your connection, authorized capabilities, and database metrics."
            }
            Self::Documents => "Browse a collection or look up a record by ID.",
            Self::Memory => "Inspect persistent memories, source evidence, and temporal history.",
            Self::Tools => "Inspect and call the database tools available to your agent.",
            Self::Credentials => "List, issue, and revoke scoped API keys on this machine.",
            Self::Archives => "Inspect backup archives and start an online backup.",
        }
    }
}

#[derive(Clone, Copy)]
#[repr(isize)]
enum Action {
    Connect = 10,
    Disconnect,
    Refresh,
    Documents,
    NextDocument,
    Inspect,
    RunTool,
    Credentials,
    NextCredential,
    Issue,
    Copy,
    Revoke,
    Archives,
    Backup,
    ListMemory,
    InspectMemory,
    MemoryHistory,
}

struct DelegateIvars {
    worker: Worker,
    ui: OnceCell<Ui>,
    state: RefCell<State>,
}

define_class!(
    #[unsafe(super = NSObject)]
    #[thread_kind = MainThreadOnly]
    #[ivars = DelegateIvars]
    struct Delegate;

    unsafe impl NSObjectProtocol for Delegate {}

    unsafe impl NSApplicationDelegate for Delegate {
        #[unsafe(method(applicationDidFinishLaunching:))]
        fn did_finish_launching(&self, _: &NSNotification) {
            let ui = Ui::new(self);
            let _ = self.ivars().ui.set(ui);
            self.navigate(Page::Connection);
            let app = NSApplication::sharedApplication(self.mtm());
            app.activate();
            self.ui().window.makeKeyAndOrderFront(None);
            // The run loop retains this timer and dispatches the matching selector on the UI thread.
            unsafe {
                NSTimer::scheduledTimerWithTimeInterval_target_selector_userInfo_repeats(
                    0.08, self, sel!(readUpdates:), None, true,
                );
            }
        }

        #[unsafe(method(applicationShouldTerminateAfterLastWindowClosed:))]
        fn terminate_after_window_closed(&self, _: &NSApplication) -> bool {
            true
        }
    }

    impl Delegate {
        #[unsafe(method(performStudioAction:))]
        fn perform_action(&self, sender: &NSButton) {
            let tag = sender.tag();
            if let Some(page) = usize::try_from(tag).ok().and_then(|index| Page::ALL.get(index)) {
                self.navigate(*page);
            } else if let Err(error) = self.action(tag) {
                self.ui().status(&error, true);
            }
        }

        #[unsafe(method(readUpdates:))]
        fn read_updates(&self, _: &NSTimer) {
            while let Ok(update) = self.ivars().worker.updates.try_recv() {
                if update.generation != self.ivars().state.borrow().generation {
                    continue;
                }
                self.ivars().state.borrow_mut().busy = false;
                match update.result {
                    Ok(reply) => self.receive(reply),
                    Err(error) => self.ui().status(&error, true),
                }
            }
        }
    }
);

impl Delegate {
    fn new(main: MainThreadMarker, worker: Worker) -> Retained<Self> {
        let this = main.alloc().set_ivars(DelegateIvars {
            worker,
            ui: OnceCell::new(),
            state: RefCell::new(State::default()),
        });
        // NSObject's initializer completes the allocated delegate while preserving its Rust ivars.
        unsafe { msg_send![super(this), init] }
    }

    fn ui(&self) -> &Ui {
        self.ivars().ui.get().expect("Studio window has launched")
    }

    fn navigate(&self, page: Page) {
        let state = self.ivars().state.borrow();
        self.ui().copy.setEnabled(state.one_time_key.is_some());
        self.ui().show(page);
    }

    fn reset_session(&self, command: Command, status: &str) -> Result<(), String> {
        let mut state = self.ivars().state.borrow_mut();
        let generation = state.generation.wrapping_add(1);
        *state = State {
            generation,
            ..State::default()
        };
        drop(state);
        self.ui().reset();
        self.navigate(Page::Connection);
        self.send(command, status)
    }

    fn send(&self, command: Command, status: &str) -> Result<(), String> {
        let mut state = self.ivars().state.borrow_mut();
        self.ivars().worker.send(state.generation, command)?;
        state.busy = true;
        self.ui().status(status, false);
        Ok(())
    }

    fn action(&self, tag: isize) -> Result<(), String> {
        let ui = self.ui();
        if tag == Action::Disconnect as isize {
            return self.reset_session(Command::Disconnect, "Disconnecting…");
        }
        if self.ivars().state.borrow().busy {
            return Err("Wait for the current request to finish.".into());
        }
        let command = match tag {
            tag if tag == Action::Connect as isize => {
                let agent = ui.connection("agent_origin", &ui.agent_key);
                let operator = ui.connection("operator_origin", &ui.operator_key);
                if agent.is_none() && operator.is_none() {
                    return Err("Enter an agent token or a local operator key.".into());
                }
                return self.reset_session(Command::Connect { agent, operator }, "Connecting…");
            }
            tag if tag == Action::Refresh as isize => Command::Refresh,
            tag if tag == Action::Documents as isize || tag == Action::NextDocument as isize => {
                let collection = ui.required("collection", "collection")?;
                let id = ui.optional("record");
                let state = self.ivars().state.borrow();
                let after_id = if tag == Action::NextDocument as isize {
                    if id.is_some() || state.document_collection.as_deref() != Some(&collection) {
                        return Err("Load this collection before requesting its next page.".into());
                    }
                    Some(
                        state
                            .document_cursor
                            .clone()
                            .ok_or("There is no next page.")?,
                    )
                } else {
                    None
                };
                drop(state);
                if after_id.is_none() {
                    let mut state = self.ivars().state.borrow_mut();
                    state.document_collection = Some(collection.clone());
                    state.document_cursor = None;
                    ui.next_document.setEnabled(false);
                }
                Command::Documents {
                    collection,
                    id,
                    after_id,
                }
            }
            tag if tag == Action::ListMemory as isize
                || tag == Action::InspectMemory as isize
                || tag == Action::MemoryHistory as isize =>
            {
                let collection = ui.required("memory_collection", "collection")?;
                let scope = ui.required("memory_scope", "scope")?;
                if !matches!(scope.as_str(), "private" | "shared") {
                    return Err("Choose private or shared memory.".into());
                }
                let view = if tag == Action::ListMemory as isize {
                    MemoryView::List
                } else {
                    let id = ui.required("memory_id", "memory ID")?;
                    if tag == Action::InspectMemory as isize {
                        MemoryView::Inspect(id)
                    } else {
                        MemoryView::History(id)
                    }
                };
                Command::Memory {
                    collection,
                    scope,
                    view,
                }
            }
            tag if tag == Action::Inspect as isize || tag == Action::RunTool as isize => {
                let name = ui.required("tool", "tool name")?;
                let tool = self
                    .ivars()
                    .state
                    .borrow()
                    .tool(&name)
                    .ok_or("The current token did not discover that tool.")?;
                if tag == Action::Inspect as isize {
                    ui.output(Page::Tools, &pretty(&tool));
                    return Ok(());
                }
                let arguments = serde_json::from_str::<Value>(&ui.input("arguments"))
                    .map_err(|_| "Enter a valid JSON object for tool arguments.")?;
                if !arguments.is_object() {
                    return Err("Enter a JSON object for tool arguments.".into());
                }
                let confirmed = tool["readOnly"] != true;
                if confirmed
                    && !self.confirm(
                        "Run database write?",
                        &format!("Run {name} with the current agent token and these arguments?"),
                        "Run write",
                    )
                {
                    return Ok(());
                }
                Command::Tool {
                    name,
                    arguments,
                    confirmed,
                }
            }
            tag if tag == Action::Credentials as isize
                || tag == Action::NextCredential as isize =>
            {
                let (tenant, partition) = ui.workspace()?;
                let state = self.ivars().state.borrow();
                let after = if tag == Action::NextCredential as isize {
                    if state.credential_workspace.as_ref()
                        != Some(&(tenant.clone(), partition.clone()))
                    {
                        return Err("Load this workspace before requesting its next page.".into());
                    }
                    Some(
                        state
                            .credential_cursor
                            .clone()
                            .ok_or("There is no next page.")?,
                    )
                } else {
                    None
                };
                drop(state);
                if after.is_none() {
                    let mut state = self.ivars().state.borrow_mut();
                    state.credential_workspace = Some((tenant.clone(), partition.clone()));
                    state.credential_cursor = None;
                    ui.next_credential.setEnabled(false);
                }
                Command::Credentials {
                    tenant,
                    partition,
                    after,
                }
            }
            tag if tag == Action::Issue as isize => {
                let (tenant, partition) = ui.workspace()?;
                let role = ui.required("role", "role")?;
                if !matches!(role.as_str(), "reader" | "writer" | "tenant_reader") {
                    return Err("Choose reader, writer, or tenant_reader.".into());
                }
                let collection = ui.optional("credential_collection");
                let ttl_seconds = ui
                    .input("ttl")
                    .trim()
                    .parse::<u64>()
                    .ok()
                    .filter(|seconds| *seconds > 0)
                    .ok_or("Enter the key lifetime in whole seconds.")?;
                if !self.confirm(
                    "Issue an agent API key?",
                    &format!(
                        "Issue the {role} role for {tenant}/{partition} for {ttl_seconds} seconds?"
                    ),
                    "Issue key",
                ) {
                    return Ok(());
                }
                self.ivars().state.borrow_mut().one_time_key = None;
                ui.copy.setEnabled(false);
                Command::Issue {
                    tenant,
                    partition,
                    role,
                    collection,
                    ttl_seconds,
                }
            }
            tag if tag == Action::Copy as isize => {
                if !self.confirm(
                    "Copy the one-time key?",
                    "macOS clipboard history and Universal Clipboard may retain this key.",
                    "Copy key",
                ) {
                    return Ok(());
                }
                let mut state = self.ivars().state.borrow_mut();
                let key = state
                    .one_time_key
                    .as_ref()
                    .ok_or("No one-time key is available.")?;
                let pasteboard = NSPasteboard::generalPasteboard();
                pasteboard.clearContents();
                // NSPasteboardTypeString is the system's plain text pasteboard type.
                if !pasteboard
                    .setString_forType(&NSString::from_str(key), unsafe { NSPasteboardTypeString })
                {
                    return Err("macOS could not copy the key.".into());
                }
                state.one_time_key = None;
                ui.copy.setEnabled(false);
                ui.status("One-time key copied.", false);
                return Ok(());
            }
            tag if tag == Action::Revoke as isize => {
                let id = ui.required("revoke", "credential ID")?;
                if !self.confirm(
                    "Revoke this credential?",
                    &format!("{id} will lose access immediately."),
                    "Revoke key",
                ) {
                    return Ok(());
                }
                Command::Revoke(id)
            }
            tag if tag == Action::Archives as isize => Command::Archives,
            tag if tag == Action::Backup as isize => {
                if !self.confirm(
                    "Create an online backup?",
                    "RelayDB may briefly pause writes while taking the snapshot.",
                    "Create backup",
                ) {
                    return Ok(());
                }
                Command::Backup
            }
            _ => return Ok(()),
        };
        self.send(command, "Working…")
    }

    fn confirm(&self, title: &str, content: &str, action: &str) -> bool {
        let alert = NSAlert::new(self.mtm());
        alert.setMessageText(&NSString::from_str(title));
        alert.setInformativeText(&NSString::from_str(content));
        alert.addButtonWithTitle(&NSString::from_str("Cancel"));
        alert.addButtonWithTitle(&NSString::from_str(action));
        alert.runModal() == NSAlertSecondButtonReturn
    }

    fn receive(&self, reply: Reply) {
        let ui = self.ui();
        let mut state = self.ivars().state.borrow_mut();
        let status = match reply {
            Reply::Overview {
                capabilities,
                metrics,
            } => {
                let first = state.capabilities.is_none() && !state.operator_connected;
                state.operator_connected = metrics.is_some();
                state.capabilities = capabilities;
                ui.overview(state.capabilities.as_ref(), metrics.as_ref());
                let connections = match (state.capabilities.is_some(), state.operator_connected) {
                    (true, true) => "Agent + local operator",
                    (true, false) => "Scoped agent",
                    (false, true) => "Local operator",
                    (false, false) => "Disconnected",
                };
                ui.connection_status
                    .setStringValue(&NSString::from_str(connections));
                if first {
                    drop(state);
                    self.navigate(Page::Overview);
                }
                "Connection verified."
            }
            Reply::Disconnected => "Disconnected.",
            Reply::Documents(value) => {
                state.document_cursor = cursor(&value, "next_cursor");
                ui.next_document.setEnabled(state.document_cursor.is_some());
                ui.output(Page::Documents, &pretty(&value));
                "Documents loaded."
            }
            Reply::Memory(value) => {
                ui.output(Page::Memory, &pretty(&value));
                "Memory loaded."
            }
            Reply::Tool(value) => {
                ui.output(Page::Tools, &pretty(&value));
                "Tool call complete."
            }
            Reply::Credentials(value) => {
                state.credential_cursor = cursor(&value, "next_after");
                ui.next_credential
                    .setEnabled(state.credential_cursor.is_some());
                ui.output(Page::Credentials, &pretty(&value));
                "Credentials loaded."
            }
            Reply::Issued { public, key } => {
                state.one_time_key = Some(key);
                ui.copy.setEnabled(true);
                ui.output(Page::Credentials, &pretty(&public));
                "Credential issued."
            }
            Reply::Revoked => {
                ui.output(
                    Page::Credentials,
                    "Credential revoked. Refresh the list for current access.",
                );
                "Credential revoked."
            }
            Reply::Archives(value) => {
                ui.output(Page::Archives, &pretty(&value));
                "Backups loaded."
            }
            Reply::BackupStarted(value) => {
                ui.output(Page::Archives, &pretty(&value));
                "Backup requested. Refresh to check progress."
            }
        };
        ui.status(status, false);
    }
}

#[derive(Default)]
struct State {
    generation: u64,
    busy: bool,
    capabilities: Option<Value>,
    operator_connected: bool,
    document_collection: Option<String>,
    document_cursor: Option<String>,
    credential_workspace: Option<(String, String)>,
    credential_cursor: Option<String>,
    one_time_key: Option<Zeroizing<String>>,
}

impl State {
    fn tool(&self, name: &str) -> Option<Value> {
        self.capabilities
            .as_ref()?
            .get("tools")?
            .as_array()?
            .iter()
            .find(|tool| tool["name"] == name)
            .cloned()
    }
}

fn cursor(value: &Value, key: &str) -> Option<String> {
    value.get(key)?.as_str().map(str::to_owned)
}

fn pretty(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_default()
}

struct Ui {
    window: Retained<NSWindow>,
    panes: Vec<Pane>,
    navigation: Vec<Retained<NSButton>>,
    fields: HashMap<&'static str, Retained<NSTextField>>,
    agent_key: Retained<NSSecureTextField>,
    operator_key: Retained<NSSecureTextField>,
    status_line: Retained<NSTextField>,
    connection_status: Retained<NSTextField>,
    overview_cards: Vec<Retained<NSTextField>>,
    copy: Retained<NSButton>,
    next_document: Retained<NSButton>,
    next_credential: Retained<NSButton>,
}

impl Ui {
    fn new(target: &Delegate) -> Self {
        let main = target.mtm();
        let bounds = rect(0.0, 0.0, WIDTH, HEIGHT);
        // The retained Rust window owns its AppKit lifetime and must not release itself on close.
        let window = unsafe {
            let window = NSWindow::initWithContentRect_styleMask_backing_defer(
                main.alloc(),
                bounds,
                NSWindowStyleMask::Titled
                    | NSWindowStyleMask::Closable
                    | NSWindowStyleMask::Miniaturizable
                    | NSWindowStyleMask::Resizable,
                NSBackingStoreType::Buffered,
                false,
            );
            window.setReleasedWhenClosed(false);
            window
        };
        window.setTitle(&NSString::from_str("RelayDB Studio"));
        window.setContentMinSize(NSSize::new(1010.0, 686.0));
        window.center();

        let content = NSView::initWithFrame(main.alloc(), bounds);
        window.setContentView(Some(&content));
        window.setBackgroundColor(Some(&NSColor::textBackgroundColor()));
        let sidebar = color_box(
            main,
            rect(0.0, 0.0, SIDEBAR, HEIGHT),
            &NSColor::windowBackgroundColor(),
            0.0,
            FILL,
        );
        content.addSubview(&sidebar);
        let divider = color_box(
            main,
            rect(SIDEBAR - 1.0, 0.0, 1.0, HEIGHT),
            &NSColor::separatorColor(),
            0.0,
            FILL,
        );
        content.addSubview(&divider);

        let mark = color_box(
            main,
            rect(21.0, 28.0, 39.0, 39.0),
            &NSColor::controlAccentColor(),
            10.0,
            TOP,
        );
        content.addSubview(&mark);
        let logo = label(
            main,
            &content,
            rect(31.0, 36.0, 22.0, 24.0),
            "R",
            21.0,
            true,
            TOP,
        );
        logo.setTextColor(Some(&NSColor::whiteColor()));
        label(
            main,
            &content,
            rect(72.0, 27.0, 116.0, 25.0),
            "RelayDB",
            21.0,
            true,
            TOP,
        );
        muted(main, &content, rect(73.0, 53.0, 100.0, 17.0), "Studio", TOP);
        muted(
            main,
            &content,
            rect(22.0, 102.0, 150.0, 19.0),
            "WORKSPACE",
            TOP,
        );
        muted(
            main,
            &content,
            rect(22.0, 283.0, 150.0, 19.0),
            "OPERATIONS",
            TOP,
        );
        let nav_tops = [128.0, 164.0, 200.0, 236.0, 272.0, 344.0, 380.0];
        let navigation = Page::ALL
            .into_iter()
            .enumerate()
            .map(|(i, page)| {
                let control = button(
                    target,
                    &content,
                    rect(20.0, nav_tops[i], 164.0, 32.0),
                    page.label(),
                    i as isize,
                    TOP,
                );
                control.setBezelStyle(NSBezelStyle::AccessoryBarAction);
                control
            })
            .collect();
        let connection_status = muted(
            main,
            &content,
            NSRect::new(NSPoint::new(22.0, 60.0), NSSize::new(164.0, 20.0)),
            "Disconnected",
            NSAutoresizingMaskOptions::empty(),
        );
        button(
            target,
            &content,
            NSRect::new(NSPoint::new(20.0, 25.0), NSSize::new(164.0, 29.0)),
            "Disconnect",
            Action::Disconnect as isize,
            NSAutoresizingMaskOptions::empty(),
        );
        let status_line = muted(
            main,
            &content,
            NSRect::new(NSPoint::new(LEFT, 22.0), NSSize::new(CONTENT, 22.0)),
            "",
            WIDE,
        );

        let mut panes = Vec::new();
        for page in Page::ALL {
            let view = NSView::initWithFrame(main.alloc(), bounds);
            view.setAutoresizingMask(WIDE | FILL);
            // Keep the workspace behind the persistent sidebar navigation; page views have no fill.
            view.setFrame(rect(LEFT, 0.0, CONTENT, HEIGHT - 55.0));
            content.addSubview(&view);
            let pane = Pane::new(target, view, page);
            pane.view.setHidden(page != Page::Connection);
            panes.push(pane);
        }
        // The workspace is constrained horizontally to leave a native, clickable sidebar.
        let pane = |page| &panes[page as usize];
        let connection = pane(Page::Connection);
        let mut fields = HashMap::new();
        fields.insert(
            "agent_origin",
            connection.field(
                "Agent API origin",
                0.0,
                170.0,
                570.0,
                "http://127.0.0.1:7400",
            ),
        );
        let agent_key = connection.secure("Scoped API key or bearer token", 0.0, 241.0, 570.0);
        fields.insert(
            "operator_origin",
            connection.field(
                "Local operator origin",
                0.0,
                379.0,
                570.0,
                "http://127.0.0.1:7401",
            ),
        );
        let operator_key = connection.secure("Local operator key", 0.0, 450.0, 570.0);
        connection.heading("Agent access", 132.0);
        connection.note("Use HTTPS for a remote RelayDB endpoint.", 310.0);
        connection.heading("Operator access", 342.0);
        connection.note(
            "Use a separate loopback-only listener enabled on this Mac.",
            517.0,
        );
        let connect = connection.action(target, "Connect", Action::Connect, 0.0, 564.0, 125.0);
        connect.setKeyEquivalent(&NSString::from_str("\r"));

        let overview = pane(Page::Overview);
        let overview_cards = [
            "DATABASE BACKEND",
            "AUTHORIZED TOOLS",
            "DATABASE SHARDS",
            "EVENT DELIVERY P95",
        ]
        .into_iter()
        .enumerate()
        .map(|(index, title)| overview.card(index, title))
        .collect::<Vec<_>>();
        overview.action(
            target,
            "Refresh summary",
            Action::Refresh,
            0.0,
            240.0,
            154.0,
        );

        let documents = pane(Page::Documents);
        fields.insert(
            "collection",
            documents.field("Collection", 0.0, 132.0, 275.0, ""),
        );
        fields.insert(
            "record",
            documents.field("Record ID (optional)", 291.0, 132.0, 294.0, ""),
        );
        documents.action(
            target,
            "Load documents",
            Action::Documents,
            0.0,
            203.0,
            148.0,
        );
        let next_document = documents.action(
            target,
            "Next page",
            Action::NextDocument,
            157.0,
            203.0,
            112.0,
        );

        let memory = pane(Page::Memory);
        fields.insert(
            "memory_collection",
            memory.field("Memory collection", 0.0, 132.0, 220.0, ""),
        );
        fields.insert(
            "memory_scope",
            memory.field("Scope", 234.0, 132.0, 125.0, "private"),
        );
        fields.insert(
            "memory_id",
            memory.field("Memory ID", 373.0, 132.0, 212.0, ""),
        );
        memory.action(
            target,
            "List memories",
            Action::ListMemory,
            0.0,
            203.0,
            118.0,
        );
        memory.action(
            target,
            "Inspect evidence",
            Action::InspectMemory,
            130.0,
            203.0,
            150.0,
        );
        memory.action(
            target,
            "Temporal history",
            Action::MemoryHistory,
            292.0,
            203.0,
            142.0,
        );

        let tools = pane(Page::Tools);
        fields.insert("tool", tools.field("Tool name", 0.0, 132.0, 355.0, ""));
        fields.insert(
            "arguments",
            tools.field("JSON arguments", 371.0, 132.0, 310.0, "{}"),
        );
        tools.action(target, "Show schema", Action::Inspect, 0.0, 203.0, 129.0);
        tools.action(target, "Run tool", Action::RunTool, 138.0, 203.0, 105.0);

        let credentials = pane(Page::Credentials);
        fields.insert("tenant", credentials.field("Tenant", 0.0, 132.0, 180.0, ""));
        fields.insert(
            "partition",
            credentials.field("Project partition", 192.0, 132.0, 180.0, ""),
        );
        credentials.action(
            target,
            "List keys",
            Action::Credentials,
            384.0,
            152.0,
            100.0,
        );
        let next_credential = credentials.action(
            target,
            "Next page",
            Action::NextCredential,
            493.0,
            152.0,
            106.0,
        );
        fields.insert(
            "role",
            credentials.field("Role", 0.0, 203.0, 129.0, "reader"),
        );
        fields.insert(
            "credential_collection",
            credentials.field("Collection (optional)", 141.0, 203.0, 177.0, ""),
        );
        fields.insert(
            "ttl",
            credentials.field("Lifetime in seconds", 330.0, 203.0, 148.0, "3600"),
        );
        credentials.action(target, "Issue key…", Action::Issue, 490.0, 223.0, 103.0);
        let copy = credentials.action(
            target,
            "Copy one-time key…",
            Action::Copy,
            602.0,
            223.0,
            150.0,
        );
        fields.insert(
            "revoke",
            credentials.field("Credential ID to revoke", 0.0, 274.0, 372.0, ""),
        );
        credentials.action(target, "Revoke key…", Action::Revoke, 384.0, 294.0, 116.0);

        let archives = pane(Page::Archives);
        archives.action(
            target,
            "Refresh backups",
            Action::Archives,
            0.0,
            132.0,
            143.0,
        );
        archives.action(
            target,
            "Create backup…",
            Action::Backup,
            152.0,
            132.0,
            143.0,
        );

        let ui = Self {
            window,
            panes,
            navigation,
            fields,
            agent_key,
            operator_key,
            status_line,
            connection_status,
            overview_cards,
            copy,
            next_document,
            next_credential,
        };
        ui.reset();
        ui.status("Connect to a RelayDB server to begin.", false);
        ui
    }

    fn show(&self, page: Page) {
        for (index, pane) in self.panes.iter().enumerate() {
            let selected = page as usize == index;
            pane.view.setHidden(!selected);
            self.navigation[index].setEnabled(!selected);
        }
    }

    fn input(&self, name: &str) -> String {
        self.fields[name].stringValue().to_string()
    }

    fn optional(&self, name: &str) -> Option<String> {
        let value = self.input(name).trim().to_owned();
        (!value.is_empty()).then_some(value)
    }

    fn required(&self, name: &str, label: &str) -> Result<String, String> {
        self.optional(name)
            .ok_or_else(|| format!("Enter a {label}."))
    }

    fn workspace(&self) -> Result<(String, String), String> {
        Ok((
            self.required("tenant", "tenant")?,
            self.required("partition", "project partition")?,
        ))
    }

    fn connection(&self, name: &str, field: &NSSecureTextField) -> Option<NewConnection> {
        let key = Zeroizing::new(field.stringValue().to_string());
        field.setStringValue(&NSString::from_str(""));
        (!key.is_empty()).then(|| NewConnection {
            origin: self.input(name).trim().into(),
            key,
        })
    }

    fn status(&self, value: &str, error: bool) {
        self.status_line.setStringValue(&NSString::from_str(value));
        let color = if error {
            NSColor::systemRedColor()
        } else {
            NSColor::secondaryLabelColor()
        };
        self.status_line.setTextColor(Some(&color));
    }

    fn overview(&self, capabilities: Option<&Value>, metrics: Option<&Value>) {
        let text = |key| capabilities.and_then(|value| value[key].as_str());
        let count = capabilities
            .and_then(|value| value["tools"].as_array())
            .map(Vec::len);
        let shards = metrics
            .and_then(|value| value["shards"].as_array())
            .map(Vec::len);
        let p95 = metrics.and_then(|value| {
            let delivery = value.get("event_delivery")?;
            (delivery.get("samples")?.as_u64()? > 0).then(|| delivery["p95_us"].to_string())
        });
        let card_values = [
            text("backend").map(|value| {
                if value == "sqlite" {
                    "SQLite".into()
                } else {
                    value.into()
                }
            }),
            count.map(|value| value.to_string()),
            shards.map(|value| value.to_string()),
            p95.map(|value| format!("{value} µs")),
        ];
        for (card, value) in self.overview_cards.iter().zip(card_values) {
            card.setStringValue(&NSString::from_str(value.as_deref().unwrap_or("—")));
        }
        for (field, default) in [
            ("tenant", "tenant"),
            ("partition", "project"),
            ("collection", "collection"),
        ] {
            if self.optional(field).is_none()
                && let Some(value) = text(default)
            {
                self.fields[field].setStringValue(&NSString::from_str(value));
            }
        }
        let tools = capabilities.and_then(|value| value["tools"].as_array());
        if let Some(tools) = tools {
            let names = tools
                .iter()
                .filter_map(|tool| tool["name"].as_str())
                .collect::<Vec<_>>();
            self.output(Page::Tools, &names.join("\n"));
            if self.optional("tool").is_none()
                && let Some(name) = names.first()
            {
                self.fields["tool"].setStringValue(&NSString::from_str(name));
            }
        }
        self.output(
            Page::Overview,
            &pretty(&json!({"agent": capabilities, "operator_metrics": metrics})),
        );
    }

    fn output(&self, page: Page, value: &str) {
        if let Some(text) = &self.panes[page as usize].output {
            text.setString(&NSString::from_str(value));
        }
    }

    fn reset(&self) {
        for page in [
            Page::Overview,
            Page::Documents,
            Page::Memory,
            Page::Tools,
            Page::Credentials,
            Page::Archives,
        ] {
            self.output(page, "Connect to a RelayDB server to load data.");
        }
        for (name, value) in [
            ("tenant", ""),
            ("partition", ""),
            ("collection", ""),
            ("record", ""),
            ("memory_collection", ""),
            ("memory_scope", "private"),
            ("memory_id", ""),
            ("arguments", "{}"),
            ("tool", ""),
            ("revoke", ""),
            ("role", "reader"),
            ("credential_collection", ""),
            ("ttl", "3600"),
        ] {
            self.fields[name].setStringValue(&NSString::from_str(value));
        }
        self.agent_key.setStringValue(&NSString::from_str(""));
        self.operator_key.setStringValue(&NSString::from_str(""));
        self.connection_status
            .setStringValue(&NSString::from_str("Disconnected"));
        for card in &self.overview_cards {
            card.setStringValue(&NSString::from_str("—"));
        }
        for control in [&self.next_document, &self.next_credential, &self.copy] {
            control.setEnabled(false);
        }
    }
}

struct Pane {
    view: Retained<NSView>,
    output: Option<Retained<NSTextView>>,
}

impl Pane {
    fn new(target: &Delegate, view: Retained<NSView>, page: Page) -> Self {
        let main = target.mtm();
        let mut pane = Self { view, output: None };
        label(
            main,
            &pane.view,
            pane.frame(0.0, 28.0, CONTENT, 46.0),
            page.label(),
            34.0,
            true,
            TOP | WIDE,
        );
        muted(
            main,
            &pane.view,
            pane.frame(0.0, 83.0, CONTENT, 23.0),
            page.description(),
            TOP | WIDE,
        );
        let result_top = match page {
            Page::Connection => return pane,
            Page::Overview => 284.0,
            Page::Documents | Page::Memory | Page::Tools => 249.0,
            Page::Credentials => 340.0,
            Page::Archives => 178.0,
        };
        let size = pane.frame(0.0, result_top, CONTENT, HEIGHT - result_top - 62.0);
        let scroll = NSScrollView::initWithFrame(main.alloc(), size);
        scroll.setHasVerticalScroller(true);
        scroll.setBorderType(NSBorderType::BezelBorder);
        scroll.setAutoresizingMask(WIDE | FILL);
        let text = NSTextView::initWithFrame(
            main.alloc(),
            NSRect::new(NSPoint::ZERO, NSSize::new(CONTENT - 2.0, 120.0)),
        );
        text.setVerticallyResizable(true);
        text.setHorizontallyResizable(false);
        text.setAutoresizingMask(WIDE);
        text.setEditable(false);
        text.setSelectable(true);
        text.setTextContainerInset(NSSize::new(10.0, 9.0));
        text.setFont(Some(&NSFont::monospacedSystemFontOfSize_weight(12.0, 0.0)));
        scroll.setDocumentView(Some(&text));
        pane.view.addSubview(&scroll);
        pane.output = Some(text);
        pane
    }

    fn frame(&self, x: f64, top: f64, width: f64, height: f64) -> NSRect {
        rect(x, top + 55.0, width, height)
    }

    fn field(
        &self,
        name: &str,
        x: f64,
        top: f64,
        width: f64,
        default: &str,
    ) -> Retained<NSTextField> {
        let main = self.view.mtm();
        label(
            main,
            &self.view,
            self.frame(x, top, width, 18.0),
            name,
            13.0,
            true,
            TOP,
        );
        let input =
            NSTextField::initWithFrame(main.alloc(), self.frame(x, top + 23.0, width, 27.0));
        input.setAutoresizingMask(TOP);
        input.setStringValue(&NSString::from_str(default));
        input.setToolTip(Some(&NSString::from_str(name)));
        input.setPlaceholderString(Some(&NSString::from_str(name)));
        self.view.addSubview(&input);
        input
    }

    fn secure(&self, name: &str, x: f64, top: f64, width: f64) -> Retained<NSSecureTextField> {
        let main = self.view.mtm();
        label(
            main,
            &self.view,
            self.frame(x, top, width, 18.0),
            name,
            13.0,
            true,
            TOP,
        );
        let input =
            NSSecureTextField::initWithFrame(main.alloc(), self.frame(x, top + 23.0, width, 27.0));
        input.setAutoresizingMask(TOP);
        input.setPlaceholderString(Some(&NSString::from_str(name)));
        self.view.addSubview(&input);
        input
    }

    fn heading(&self, value: &str, top: f64) {
        label(
            self.view.mtm(),
            &self.view,
            self.frame(0.0, top, 600.0, 28.0),
            value,
            19.0,
            true,
            TOP,
        );
    }

    fn note(&self, value: &str, top: f64) {
        muted(
            self.view.mtm(),
            &self.view,
            self.frame(0.0, top, 640.0, 21.0),
            value,
            TOP,
        );
    }

    fn action(
        &self,
        target: &Delegate,
        title: &str,
        action: Action,
        x: f64,
        top: f64,
        width: f64,
    ) -> Retained<NSButton> {
        button(
            target,
            &self.view,
            self.frame(x, top, width, 32.0),
            title,
            action as isize,
            TOP,
        )
    }

    fn card(&self, index: usize, title: &str) -> Retained<NSTextField> {
        let main = self.view.mtm();
        let x = 178.0 * index as f64;
        self.view.addSubview(&color_box(
            main,
            self.frame(x, 144.0, 166.0, 81.0),
            &NSColor::windowBackgroundColor(),
            9.0,
            TOP,
        ));
        muted(
            main,
            &self.view,
            self.frame(x + 12.0, 155.0, 151.0, 19.0),
            title,
            TOP,
        );
        label(
            main,
            &self.view,
            self.frame(x + 12.0, 179.0, 151.0, 33.0),
            "—",
            24.0,
            true,
            TOP,
        )
    }
}

fn rect(x: f64, top: f64, width: f64, height: f64) -> NSRect {
    NSRect::new(
        NSPoint::new(x, HEIGHT - top - height),
        NSSize::new(width, height),
    )
}

fn color_box(
    main: MainThreadMarker,
    frame: NSRect,
    color: &NSColor,
    corner: f64,
    resize: NSAutoresizingMaskOptions,
) -> Retained<NSBox> {
    let shape = NSBox::initWithFrame(main.alloc(), frame);
    shape.setBoxType(NSBoxType::Custom);
    shape.setBorderWidth(0.0);
    shape.setCornerRadius(corner);
    shape.setFillColor(color);
    shape.setAutoresizingMask(resize);
    shape
}

fn label(
    main: MainThreadMarker,
    view: &NSView,
    frame: NSRect,
    value: &str,
    size: f64,
    bold: bool,
    resize: NSAutoresizingMaskOptions,
) -> Retained<NSTextField> {
    let label = NSTextField::labelWithString(&NSString::from_str(value), main);
    label.setFrame(frame);
    let font = if bold {
        NSFont::boldSystemFontOfSize(size)
    } else {
        NSFont::systemFontOfSize(size)
    };
    label.setFont(Some(&font));
    label.setAutoresizingMask(resize);
    view.addSubview(&label);
    label
}

fn muted(
    main: MainThreadMarker,
    view: &NSView,
    frame: NSRect,
    value: &str,
    resize: NSAutoresizingMaskOptions,
) -> Retained<NSTextField> {
    let label = label(main, view, frame, value, 12.0, false, resize);
    label.setTextColor(Some(&NSColor::secondaryLabelColor()));
    label
}

fn button(
    target: &Delegate,
    view: &NSView,
    frame: NSRect,
    title: &str,
    tag: isize,
    resize: NSAutoresizingMaskOptions,
) -> Retained<NSButton> {
    // The delegate outlives the menu and provides this selector with an NSButton parameter.
    let button = unsafe {
        NSButton::buttonWithTitle_target_action(
            &NSString::from_str(title),
            Some(target),
            Some(sel!(performStudioAction:)),
            target.mtm(),
        )
    };
    button.setFrame(frame);
    button.setTag(tag);
    button.setAutoresizingMask(resize);
    view.addSubview(&button);
    button
}

fn menu(main: MainThreadMarker) -> Retained<NSMenu> {
    let menu = NSMenu::new(main);
    for (group, items) in [
        (
            "RelayDB Studio",
            vec![("Quit RelayDB Studio", sel!(terminate:), "q")],
        ),
        (
            "Edit",
            vec![
                ("Cut", sel!(cut:), "x"),
                ("Copy", sel!(copy:), "c"),
                ("Paste", sel!(paste:), "v"),
                ("Select All", sel!(selectAll:), "a"),
            ],
        ),
    ] {
        let sub = NSMenu::initWithTitle(main.alloc(), &NSString::from_str(group));
        for (title, action, key) in items {
            // Standard AppKit responder selectors receive the menu item as their one argument.
            let item = unsafe {
                NSMenuItem::initWithTitle_action_keyEquivalent(
                    main.alloc(),
                    &NSString::from_str(title),
                    Some(action),
                    &NSString::from_str(key),
                )
            };
            sub.addItem(&item);
        }
        let item = NSMenuItem::new(main);
        item.setSubmenu(Some(&sub));
        menu.addItem(&item);
    }
    menu
}
