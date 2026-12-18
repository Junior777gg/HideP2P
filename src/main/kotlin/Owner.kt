import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch

class Owner<T>(private val slave: T) {
    private val commands = Channel<T.() -> Unit>(Channel.UNLIMITED)
    private val scope = CoroutineScope(Dispatchers.Default)

    init {
        scope.launch {
            for (command in commands) {
                slave.command()
            }
        }
    }

    suspend fun <R> execute(command: T.() -> R): R {
        val result = CompletableDeferred<R>()
        commands.send {
            try {
                result.complete(this.command())
            } catch (e: Exception) {
                result.completeExceptionally(e)
            }
        }
        return result.await()
    }

    fun close() {
        commands.close()
        scope.cancel()
    }
}