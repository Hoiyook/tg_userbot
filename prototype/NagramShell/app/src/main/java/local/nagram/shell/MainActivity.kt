package local.nagram.shell

import android.annotation.SuppressLint
import android.os.Bundle
import android.webkit.JavascriptInterface
import android.webkit.WebChromeClient
import android.webkit.WebResourceError
import android.webkit.WebResourceRequest
import android.webkit.WebView
import android.webkit.WebViewClient
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import com.google.accompanist.swiperefresh.rememberSwipeRefreshState
import com.google.accompanist.swiperefresh.SwipeRefresh
import com.google.accompanist.swiperefresh.SwipeRefreshIndicator
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.border
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.Button
import androidx.compose.material3.lightColorScheme
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.LocalLifecycleOwner
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.compose.ui.viewinterop.AndroidView
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import java.net.URLEncoder

/**
 * 主界面 = 配置页（未配置时）或后端看板 WebView。
 *
 * 壳只记住「服务器地址 + token」一件事：看板 HTML 由 userbot 进程 serve
 * （?token= 引导一次进 localStorage），同源免 CORS；改 UI 不用发 APK。
 * 打开 app 时顺带补投离线暂存的分享。
 */
// ── 白色主题设计令牌（2026-11-08 重设计）──────────────────
// M3 默认 baseline 是重紫色调（旧版按钮全紫、黑底蓝字显闷）——换
// 本项目看板网页同款蓝做主色，整体白底灰字。
internal val BgApp = Color(0xFFF6F8FB)      // app 背景：冷灰白
internal val CardWhite = Color(0xFFFFFFFF)  // 卡片/底栏纯白
internal val Hairline = Color(0xFFE6EAF0)   // 描边/细分隔线
internal val Brand = Color(0xFF2563EB)      // 主色（看板网页同款蓝）
internal val BrandSoft = Color(0xFFEAF1FE)  // 主色淡底（选中页签药丸）
internal val InkStrong = Color(0xFF0F172A)  // 主文字
internal val InkMut = Color(0xFF64748B)     // 次要文字
internal val Danger = Color(0xFFDC2626)     // 危险操作（删除）

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent {
            MaterialTheme(
                colorScheme = lightColorScheme(
                    primary = Brand,
                    background = BgApp,
                    surface = CardWhite,
                ),
            ) {
                Surface(modifier = Modifier.fillMaxSize(), color = BgApp) {
                    App()
                }
            }
        }
    }
}

@Composable
fun App() {
    val ctx = LocalContext.current
    var configured by rememberSaveable { mutableStateOf(Prefs.configured(ctx)) }
    var editing by rememberSaveable { mutableStateOf(false) }
    // 离线暂存明细页（2026-11-18 owner：要能看见排队里有什么）
    var showSpool by rememberSaveable { mutableStateOf(false) }
    var spoolVersion by rememberSaveable { mutableIntStateOf(0) }   // 删除条目后 +1 触发重读
    var spoolNote by remember { mutableStateOf("") }
    var tab by rememberSaveable { mutableStateOf("panel") }
    var flushTrigger by remember { mutableIntStateOf(0) }
    // TG记录列表刷新版本：后台扫描/增删条目后 +1，TG记录页重读 Prefs
    var tgVersion by remember { mutableIntStateOf(0) }

    // 补投触发点：启动、回到前台（ON_RESUME）、配置保存后。此前只在
    // Activity 创建时跑一次——app 进程一直活着时，离线暂存可能永远不补。
    LaunchedEffect(flushTrigger) {
        val res = withContext(Dispatchers.IO) { Api.flushSpool(ctx) }
        withContext(Dispatchers.IO) { TgRecords.flush(ctx) }
        tgVersion++
        spoolNote = when {
            res.remaining > 0 && res.dropped > 0 ->
                "⏳ 有 ${res.remaining} 条离线分享待补投" +
                    "（${res.dropped} 条永久失败已丢弃）"
            res.remaining > 0 -> "⏳ 有 ${res.remaining} 条离线分享待补投"
            res.dropped > 0 -> "⚠️ ${res.dropped} 条离线分享无法受理，已丢弃"
            else -> ""
        }
    }
    // TG记录后台定时扫描（2026-12-18）：不依赖当前页签，进程活着就一直
    // 逐条投递；只有 userbot 受理成功才转完成，瞬时失败退避重投。
    LaunchedEffect(Unit) {
        while (true) {
            delay(TgRecords.SCAN_INTERVAL_MS)
            val changed = withContext(Dispatchers.IO) { TgRecords.flush(ctx) }
            if (changed) tgVersion++
        }
    }
    val lifecycleOwner = LocalLifecycleOwner.current
    DisposableEffect(lifecycleOwner) {
        var resumedOnce = false
        val observer = LifecycleEventObserver { _, event ->
            if (event == Lifecycle.Event.ON_RESUME) {
                // 首次 ON_RESUME 与上面的初始 LaunchedEffect 重合，跳过；
                // 之后的每次回到前台都补投一次
                if (resumedOnce) flushTrigger++ else resumedOnce = true
            }
        }
        lifecycleOwner.lifecycle.addObserver(observer)
        onDispose { lifecycleOwner.lifecycle.removeObserver(observer) }
    }

    // 离线暂存明细（2026-11-18 owner：要能看见排队里有什么）
    if (showSpool) {
        SpoolDetailScreen(
            onClose = { showSpool = false },
            version = spoolVersion,
            onChanged = { spoolVersion++ },
        )
        return
    }
    // 未配置：先全屏走配置页（配好才出现双页签）
    if (!configured || editing) {
        ConfigScreen(
            onCancel = { if (configured) editing = false },
            onSaved = {
                // 以 Prefs 的真实状态为准：只填了 bot token 之类不能算配置完成
                configured = Prefs.configured(ctx)
                editing = false
                flushTrigger++
            },
        )
        return
    }

    // 已配置：面板 / 脚本 双页签（2026-11-07 合并 ScriptRunner）
    // statusBarsPadding：Android 15 强制 edge-to-edge，不垫高会顶到状态栏
    Column(Modifier.fillMaxSize().background(BgApp).statusBarsPadding()) {
        Box(Modifier.weight(1f)) {
            when {
                tab == "spool" -> SpoolDetailScreen(
                    onClose = { tab = "panel" },
                    version = spoolVersion,
                    onChanged = { spoolVersion++ },
                )
                tab == "scripts" -> ScriptsScreen()
                tab == "tgrecords" -> TgRecordsScreen(
                    version = tgVersion,
                    onChanged = { tgVersion++; flushTrigger++ },
                )
                Prefs.httpConfigured(ctx) -> DashboardScreen(
                    onEdit = { editing = true },
                    onOpenSpool = { showSpool = true },
                    spoolNote = spoolNote,
                )
                // 只配了 Telegram 通道（服务器地址选填）：没有可加载的
                // 看板地址，绝不能拿空 URL 去 loadUrl（会摔在错误页）
                else -> TelegramOnlyScreen(
                    onEdit = { editing = true },
                    onOpenSpool = { showSpool = true },
                    spoolNote = spoolNote,
                )
            }
        }
        // navigationBarsPadding：三键导航的返回/主屏/最近任务键叠在屏幕
        // 最底部——不垫高的话底栏页签被系统键挡住点不到（2026-11-08
        // 模拟器实测：点「脚本」页签全打在最近任务键上）
        Box(Modifier.fillMaxWidth().height(1.dp).background(Hairline))
        Row(Modifier.fillMaxWidth().background(CardWhite)
                .navigationBarsPadding()
                .padding(vertical = 6.dp)) {
            TabItem("🌐 面板", tab == "panel", Modifier.weight(1f)) {
                tab = "panel"
            }
            TabItem("🛠 脚本", tab == "scripts", Modifier.weight(1f)) {
                tab = "scripts"
            }
            TabItem("📥 暂存", tab == "spool", Modifier.weight(1f)) {
                tab = "spool"
            }
            TabItem("📝 TG记录", tab == "tgrecords", Modifier.weight(1f)) {
                tab = "tgrecords"
            }
        }
    }
}

@Composable
fun TabItem(label: String, selected: Boolean, modifier: Modifier,
            onClick: () -> Unit) {
    // 药丸式页签：选中 = 淡蓝底胶囊 + 主色半粗字；未选中 = 灰字
    Box(modifier.clickable(onClick = onClick),
        contentAlignment = Alignment.Center) {
        Row(
            // 2026-12-18 四页签：收窄内外边距，4 个等宽页签在窄屏不挤出屏幕
            Modifier
                .padding(horizontal = 4.dp, vertical = 4.dp)
                .background(if (selected) BrandSoft else Color.Transparent,
                    RoundedCornerShape(50))
                .padding(horizontal = 8.dp, vertical = 8.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Text(label, fontSize = 13.sp, maxLines = 1, softWrap = false,
                 fontWeight = if (selected) FontWeight.SemiBold
                              else FontWeight.Normal,
                 color = if (selected) Brand else InkMut)
        }
    }
}

@Composable
fun TelegramOnlyScreen(onEdit: () -> Unit, onOpenSpool: () -> Unit,
                       spoolNote: String) {
    Column(
        modifier = Modifier
            .fillMaxSize()
            .padding(24.dp),
        verticalArrangement = Arrangement.Center,
    ) {
        Text("✅ 分享直达已就绪", color = InkStrong, fontSize = 26.sp,
             fontWeight = FontWeight.Bold)
        Spacer(Modifier.height(14.dp))
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .background(CardWhite, RoundedCornerShape(14.dp))
                .border(1.dp, Hairline, RoundedCornerShape(14.dp))
                .padding(16.dp),
        ) {
            Text(
                "用法：任意 app 里点「分享」→ 选「存到下载器」→ 提示已通过"
                        + " Telegram 转交即可，进度与结果看 Telegram 控制面板"
                        + "（📲 分享直达通知 + bot 菜单）",
                color = InkMut, fontSize = 14.sp, lineHeight = 20.sp,
            )
        }
        if (spoolNote.isNotEmpty()) {
            Spacer(Modifier.height(12.dp))
            Text(spoolNote + "（点击查看）",
                 color = Color(0xFFB45309), fontSize = 14.sp,
                 modifier = Modifier.clickable { onOpenSpool() })
        }
        Spacer(Modifier.height(20.dp))
        Text(
            "看板仪表盘需要「服务器直连」地址：家里同一 WiFi 填"
                    + " http://<Mac的IP>:8765，外出填 https://<你的>.ts.net"
                    + "（两个都填自动切换；token 见 tg_secrets.json api 段）。"
                    + "填了以后打开 app 就是实时仪表盘",
            color = InkMut, fontSize = 13.sp, lineHeight = 19.sp,
        )
        Spacer(Modifier.height(24.dp))
        OutlinedButton(onClick = onEdit, modifier = Modifier.fillMaxWidth()) {
            Text("⚙ 重新配置", fontSize = 16.sp)
        }
    }
}

@Composable
fun ConfigScreen(onSaved: () -> Unit, onCancel: (() -> Unit)?) {
    val ctx = LocalContext.current
    // rememberSaveable：转屏/系统回收不丢用户已经输入的长 token
    var url by rememberSaveable { mutableStateOf(Prefs.homeUrl(ctx)) }
    var awayUrl by rememberSaveable { mutableStateOf(Prefs.awayUrl(ctx)) }
    var token by rememberSaveable { mutableStateOf(Prefs.token(ctx)) }
    var botToken by rememberSaveable { mutableStateOf(Prefs.botToken(ctx)) }
    var chatId by rememberSaveable { mutableStateOf(Prefs.chatId(ctx)) }
    var note by remember { mutableStateOf("") }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .background(BgApp)
            .statusBarsPadding()
            .verticalScroll(rememberScrollState())
            .padding(20.dp),
    ) {
        Spacer(Modifier.height(28.dp))
        Text("🧰 个人工具箱", color = InkStrong, fontSize = 26.sp,
             fontWeight = FontWeight.Bold)
        Text("连接你的下载控制台", color = InkMut, fontSize = 14.sp)
        Spacer(Modifier.height(20.dp))

        ConfigCard("① Telegram 中转 · 推荐",
            "分享走 Bot API，任何网络都能用，不与代理冲突。" +
                "bot token 找管理 bot 的 @BotFather 看；" +
                "数字 ID 向 @userinfobot 发消息可查") {
            OutlinedTextField(
                value = botToken,
                onValueChange = { botToken = it },
                label = { Text("Bot Token（与数字 ID 一起填，如 123456:ABC-xxx）") },
                visualTransformation = PasswordVisualTransformation(),
                modifier = Modifier.fillMaxWidth(),
                singleLine = true,
            )
            Spacer(Modifier.height(10.dp))
            OutlinedTextField(
                value = chatId,
                onValueChange = { chatId = it },
                label = { Text("你的数字 ID（纯数字，与 Bot Token 一起填）") },
                modifier = Modifier.fillMaxWidth(),
                singleLine = true,
            )
        }
        Spacer(Modifier.height(12.dp))
        ConfigCard("② 服务器直连 · 选填",
            "家里地址同一 WiFi 时最快；外出用外网地址（Tailscale）。两个" +
                "都填时 app 自动探活选路（零权限，随网络环境自动切换）；" +
                "token 见 tg_secrets.json 的 api 段") {
            OutlinedTextField(
                value = url,
                onValueChange = { url = it },
                label = { Text("家里地址（如 http://192.168.31.161:8765）") },
                modifier = Modifier.fillMaxWidth(),
                singleLine = true,
            )
            Spacer(Modifier.height(10.dp))
            OutlinedTextField(
                value = awayUrl,
                onValueChange = { awayUrl = it },
                label = { Text("外网地址（如 https://xxx.ts.net）") },
                modifier = Modifier.fillMaxWidth(),
                singleLine = true,
            )
            Spacer(Modifier.height(10.dp))
            OutlinedTextField(
                value = token,
                onValueChange = { token = it },
                label = { Text("API 访问令牌（服务器开了鉴权就必填）") },
                visualTransformation = PasswordVisualTransformation(),
                modifier = Modifier.fillMaxWidth(),
                singleLine = true,
            )
        }
        Spacer(Modifier.height(20.dp))
        Button(
            onClick = {
                val tgAny = botToken.isNotBlank() || chatId.isNotBlank()
                val tgComplete = botToken.isNotBlank() && chatId.isNotBlank()
                val chatNumeric = chatId.isBlank() ||
                    chatId.trim().toLongOrNull() != null
                val httpOk = listOf(url.trim(), awayUrl.trim()).any {
                    it.startsWith("http://") || it.startsWith("https://")
                }
                when {
                    tgAny && !tgComplete -> {
                        note = "Telegram 中转需要同时填写 Bot Token 和数字 ID" +
                            "（两项要么都填，要么都不填）"
                        return@Button
                    }
                    !chatNumeric -> {
                        note = "数字 ID 必须是纯数字（如 5452449426）"
                        return@Button
                    }
                    !tgComplete && !httpOk -> {
                        note = "至少配置 Telegram 中转（Token + 数字 ID）" +
                            "或服务器地址（以 http:// / https:// 开头）"
                        return@Button
                    }
                }
                Prefs.save(ctx, url, awayUrl, token, botToken, chatId)
                onSaved()
            },
            modifier = Modifier.fillMaxWidth().height(50.dp),
            shape = RoundedCornerShape(12.dp),
        ) { Text("保存并打开控制台", fontSize = 16.sp) }
        if (note.isNotEmpty()) {
            Spacer(Modifier.height(8.dp))
            Text(note, color = Danger, fontSize = 13.sp)
        }
        if (onCancel != null) {
            Spacer(Modifier.height(6.dp))
            TextButton(onClick = onCancel, modifier = Modifier.fillMaxWidth()) {
                Text("返回看板", color = InkMut)
            }
        }
        Spacer(Modifier.height(28.dp))
    }
}

/** 白底描边配置分区卡：标题 + 说明 + 字段内容。 */
@Composable
private fun ConfigCard(title: String, desc: String,
                       content: @Composable () -> Unit) {
    Column(
        modifier = Modifier
            .fillMaxWidth()
            .background(CardWhite, RoundedCornerShape(16.dp))
            .border(1.dp, Hairline, RoundedCornerShape(16.dp))
            .padding(16.dp),
    ) {
        Text(title, color = InkStrong, fontSize = 15.sp,
             fontWeight = FontWeight.SemiBold)
        Spacer(Modifier.height(4.dp))
        Text(desc, color = InkMut, fontSize = 12.sp)
        Spacer(Modifier.height(12.dp))
        content()
    }
}

@SuppressLint("SetJavaScriptEnabled")
@Composable
fun DashboardScreen(onEdit: () -> Unit, onOpenSpool: () -> Unit,
                    spoolNote: String) {
    val ctx = LocalContext.current
    var base by remember { mutableStateOf(Prefs.resolveCached(ctx)) }
    val token = Prefs.token(ctx)
    // token 可能含 + / = 等字符（base64）——不编码会被 query 解码成空格
    val encodedToken = URLEncoder.encode(token, "UTF-8")
    val target = if (token.isNotEmpty()) "$base/?token=$encodedToken" else "$base/"
    val refreshTrigger = remember { mutableStateOf(0) }
    val probeTrigger = remember { mutableStateOf(0) }
    var refreshing by remember { mutableStateOf(false) }
    val swipeState = rememberSwipeRefreshState(isRefreshing = refreshing)

    // 双地址探活选路（2026-11-08）：家里 WiFi 时内网地址秒回赢；外出时
    // 内网超时自动切外网地址。赢家写缓存（下次打开即用对的路），与本轮
    // 加载地址不同时重载 WebView。
    //
    // 注意判据必须比 base，不能比 lastGood：ShareReceiver 的
    // postEnqueue 也会更新 lastGood，若它先把 lastGood 改成新赢家，
    // 这里会误以为「缓存已经对了」而跳过 base 更新，看板就卡在死地址。
    LaunchedEffect(probeTrigger.value) {
        val winner = withContext(Dispatchers.IO) { Api.probeBoth(ctx) }
        if (winner.isNotEmpty()) {
            if (Prefs.lastGood(ctx) != winner) Prefs.setLastGood(ctx, winner)
            if (winner != base) {
                base = winner
                refreshTrigger.value += 1
            }
        }
    }

    // 服务端构建号核对（2026-11-27）：WebView 只在地址/触发器变化时
    // loadUrl，服务端重启部署后看板会一直停在旧 HTML（SSE 会自动重连，
    // 看着像活的）。回到前台时比对 /api/version 的 commit，变了就重载。
    val lifecycleOwner = LocalLifecycleOwner.current
    DisposableEffect(lifecycleOwner) {
        val obs = LifecycleEventObserver { _, event ->
            if (event == Lifecycle.Event.ON_RESUME) {
                probeTrigger.value += 1
                // 记下加载时的构建号；首次为空时只记录不重载
                val loaded = Prefs.loadedBuild(ctx)
                Thread {
                    val cur = Api.buildOf(ctx)
                    if (cur.isNotEmpty()) {
                        if (loaded.isNotEmpty() && cur != loaded) {
                            refreshTrigger.value += 1
                        }
                        Prefs.setLoadedBuild(ctx, cur)
                    }
                }.start()
            }
        }
        lifecycleOwner.lifecycle.addObserver(obs)
        onDispose { lifecycleOwner.lifecycle.removeObserver(obs) }
    }

    Box(Modifier.fillMaxSize()) {
        // 下拉刷新：SwipeRefresh 包 WebView——WebView 内部滚动到顶时
        // 才触发刷新手势，刷新 = 用同一个 URL 重新 loadUrl（看板由后端
        // serve，no-store 保证拿到最新版）。refreshing 由 WebViewClient
        // 的 onPageFinished/onReceivedError 收尾，否则指示器永远不转。
        SwipeRefresh(
            state = swipeState,
            onRefresh = {
                refreshing = true
                refreshTrigger.value += 1
                probeTrigger.value += 1
            },
            modifier = Modifier.fillMaxSize(),
            indicator = { state, trigger ->
                SwipeRefreshIndicator(
                    state = state,
                    refreshTriggerDistance = trigger,
                    scale = true,
                    backgroundColor = Color.White,
                    contentColor = Color(0xFF2563EB),
                )
            },
        ) {
            val currentTarget = target
            // tag 里带 refreshTrigger：下拉刷新时 URL 不变也要重新 loadUrl；
            // 而普通重组（spoolNote 变化等）tag 不变，不会冲掉看板 JS 状态
            val loadKey = "${refreshTrigger.value}|$currentTarget"
            AndroidView(
                modifier = Modifier.fillMaxSize(),
                factory = { context ->
                    WebView(context).apply {
                        settings.javaScriptEnabled = true
                        settings.domStorageEnabled = true
                        // 不设 WebChromeClient 时 confirm() 立即返回 false、
                        // prompt() 立即返回 null——看板「移除队列」和 401
                        // 令牌输入框会静默失效（浏览器/PWA 里正常）
                        webChromeClient = WebChromeClient()
                        webViewClient = object : WebViewClient() {
                            // 外部链接跳系统浏览器（2026-11-13）：看板
                            // 失败列表的 iwara 链接 target=_blank，默认
                            // 行为会在面板 WebView 里直接导航走，看板被
                            // 破坏。非面板地址一律交给系统浏览器。
                            override fun shouldOverrideUrlLoading(
                                view: WebView?, request: WebResourceRequest?
                            ): Boolean {
                                val u = request?.url ?: return false
                                val base = Prefs.resolveCached(ctx)
                                val sameSite = base.isNotEmpty() &&
                                    (u.toString().startsWith(base))
                                if (sameSite || u.scheme == "about") {
                                    return false   // 面板内导航照常
                                }
                                try {
                                    ctx.startActivity(
                                        android.content.Intent(
                                            android.content.Intent.ACTION_VIEW,
                                            u))
                                } catch (_: Exception) {
                                }
                                return true   // WebView 不导航
                            }

                            override fun onPageFinished(
                                view: WebView?, url: String?
                            ) {
                                refreshing = false
                            }

                            override fun onReceivedError(
                                view: WebView?,
                                request: WebResourceRequest?,
                                error: WebResourceError?,
                            ) {
                                super.onReceivedError(view, request, error)
                                refreshing = false
                            }
                        }
                        // 看板 401 时把修正后的 token 回写原生配置；
                        // 浏览器里 window.NagramShell 不存在，自然跳过
                        addJavascriptInterface(TokenBridge(context), "NagramShell")
                        tag = loadKey
                        loadUrl(currentTarget)
                    }
                },
                update = { webView ->
                    // Compose 每次重组都会调 update；无条件 loadUrl 会
                    // 把看板 JS 状态（文件管理器路径/勾选）冲掉，首次
                    // 组合还会与 factory 里的 loadUrl 叠加成两次加载
                    if (webView.tag != loadKey) {
                        webView.tag = loadKey
                        webView.loadUrl(currentTarget)
                    }
                },
                onRelease = { it.destroy() },
            )
        }
        if (spoolNote.isNotEmpty()) {
            Text(
                spoolNote + "（点击查看）",
                color = Color(0xFFB45309), fontSize = 12.sp,
                modifier = Modifier
                    .fillMaxWidth()
                    .clickable { onOpenSpool() }
                    .padding(top = 44.dp)
                    .background(Color(0xFFFEF3C7))
                    .padding(horizontal = 14.dp, vertical = 6.dp),
            )
        }
        // 悬浮配置球：悬在看板底部导航上方，不占布局、不挡内容
        TextButton(
            onClick = onEdit,
            modifier = Modifier
                .align(Alignment.BottomEnd)
                .padding(end = 14.dp, bottom = 146.dp)
                .background(Color.White, CircleShape)
                .border(1.dp, Color(0xFFE2E8F0), CircleShape)
                .size(48.dp),
        ) {
            Text("⚙", fontSize = 20.sp, color = Color(0xFF334155))
        }
    }
}

/**
 * 看板 JS bridge（只暴露一个写 token 的方法）。
 *
 * 看板的 401 处理在浏览器里是 prompt + localStorage；在 WebView 里
 * 额外调用 `NagramShell.saveToken(t)`，把修正后的 token 回写原生
 * Prefs——否则下次 loadUrl 又用旧 token 覆盖 localStorage，永远修不好。
 */
private class TokenBridge(private val ctx: android.content.Context) {
    @JavascriptInterface
    fun saveToken(token: String) {
        if (token.isNotBlank()) Prefs.saveToken(ctx, token)
    }
}

/**
 * 离线暂存明细（2026-11-18 owner：要能看见排队里有什么）。
 *
 * 每条：文本前 60 字 + 🗑 删除；删除即从 spool 移除（该条不再补投）。
 * version 变化触发重读（删除后列表刷新）。
 */
@Composable
fun SpoolDetailScreen(onClose: () -> Unit, version: Int, onChanged: () -> Unit) {
    val ctx = LocalContext.current
    // version 变化（含首次进入）才重读 spool；删除是同步操作，直接本地过滤
    var items by remember(version) {
        mutableStateOf(Prefs.spoolAll(ctx))
    }
    val pending = items.filter { it.relayedAt == null }
    val relayed = items.filter { it.relayedAt != null }
        .sortedByDescending { it.relayedAt }
    Column(
        modifier = Modifier
            .fillMaxSize()
            .statusBarsPadding()
            .navigationBarsPadding()
            .background(BgApp)
            .padding(16.dp),
    ) {
        Row(
            Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.SpaceBetween,
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Text("📥 分享记录",
                 fontWeight = FontWeight.Bold, fontSize = 16.sp)
            Row {
                // 导出（2026-11-19 owner）：全部记录拼可读文本走系统分享
                // 面板——SharedPreferences 卸载即失，导出是留存手段
                val exportCtx = LocalContext.current
                TextButton(onClick = {
                    val text = buildString {
                        appendLine("📥 Nagram Shell 分享记录")
                        appendLine("导出时间：${java.text.SimpleDateFormat(
                            "yyyy-MM-dd HH:mm",
                            java.util.Locale.getDefault()
                        ).format(java.util.Date())}")
                        appendLine()
                        val all = Prefs.spoolAll(exportCtx)
                        val pending = all.filter { it.relayedAt == null }
                        val relayed = all.filter { it.relayedAt != null }
                            .sortedByDescending { it.relayedAt }
                        appendLine("== 排队中（${pending.size}）==")
                        for (it2 in pending) appendLine("⏳ ${it2.text}")
                        appendLine()
                        appendLine("== 已转交 bot（${relayed.size}）==")
                        val fmt = java.text.SimpleDateFormat(
                            "yyyy-MM-dd HH:mm", java.util.Locale.getDefault())
                        for (it2 in relayed) appendLine(
                            "✅ ${fmt.format(java.util.Date((it2.relayedAt ?: 0) * 1000))} ${it2.text}")
                    }
                    val send = android.content.Intent(
                        android.content.Intent.ACTION_SEND).apply {
                        type = "text/plain"
                        putExtra(android.content.Intent.EXTRA_TEXT, text)
                        putExtra(android.content.Intent.EXTRA_TITLE,
                                 "Nagram Shell 分享记录")
                    }
                    exportCtx.startActivity(
                        android.content.Intent.createChooser(send, "导出分享记录"))
                }) { Text("📤 导出") }
                TextButton(onClose) { Text("完成") }
            }
        }
        Text(
            "排队 ${pending.size}/200 · 已转交 ${relayed.size}。" +
                "排队中的在有网时自动补投；🗑 移除 = 放弃该条",
            color = InkMut, fontSize = 12.sp, lineHeight = 17.sp,
        )
        Spacer(Modifier.height(8.dp))
        if (items.isEmpty()) {
            Spacer(Modifier.height(24.dp))
            Text("还没有分享记录——任意 app 里点「分享」→ 选「存到下载器」",
                 color = InkMut, fontSize = 14.sp)
            return@Column
        }
        // 排队区
        if (pending.isNotEmpty()) {
            Text("⏳ 排队中（${pending.size}）",
                 fontWeight = FontWeight.Bold, fontSize = 13.sp,
                 color = Color(0xFFB45309))
            Spacer(Modifier.height(4.dp))
            for (item in pending) {
                SpoolRecordRow(item, relayed = false, onChanged = onChanged)
            }
            Spacer(Modifier.height(10.dp))
        }
        // 已转交区（历史记录）
        if (relayed.isNotEmpty()) {
            Text("✅ 已转交 bot（${relayed.size}）",
                 fontWeight = FontWeight.Bold, fontSize = 13.sp,
                 color = Color(0xFF16A34A))
            Spacer(Modifier.height(4.dp))
            for (item in relayed) {
                SpoolRecordRow(item, relayed = true, onChanged = onChanged)
            }
        }
    }
}

@Composable
fun SpoolRecordRow(item: SpoolItem, relayed: Boolean, onChanged: () -> Unit) {
    val ctx = LocalContext.current
    Card(colors = CardDefaults.cardColors(containerColor = CardWhite)) {
        Row(
            Modifier.fillMaxWidth().padding(10.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Column(Modifier.weight(1f)) {
                Text(
                    item.text.take(60) +
                        if (item.text.length > 60) "…" else "",
                    fontSize = 13.sp, lineHeight = 18.sp,
                )
                if (relayed) {
                    val t = item.relayedAt ?: 0L
                    Text(
                        "✅ 已转交 " + java.text.SimpleDateFormat(
                            "MM-dd HH:mm",
                            java.util.Locale.getDefault()
                        ).format(java.util.Date(t * 1000)),
                        fontSize = 11.sp, color = Color(0xFF16A34A),
                    )
                }
            }
            TextButton(onClick = {
                Prefs.spoolRemove(ctx, item.id)
                onChanged()   // version+1 → remember(version) 重读 spool
            }) { Text("🗑") }
        }
    }
}
