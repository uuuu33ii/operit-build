package com.ai.assistance.operit.data.preferences

import android.content.Context
import androidx.datastore.core.DataStore
import androidx.datastore.preferences.core.Preferences
import androidx.datastore.preferences.core.booleanPreferencesKey
import androidx.datastore.preferences.core.edit
import androidx.datastore.preferences.core.intPreferencesKey
import androidx.datastore.preferences.core.stringPreferencesKey
import androidx.datastore.preferences.preferencesDataStore
import java.util.UUID
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking

private val Context.externalHttpApiDataStore: DataStore<Preferences> by preferencesDataStore(
    name = "external_http_api_preferences"
)

data class ExternalHttpApiConfig(
    val enabled: Boolean,
    val port: Int,
    val bearerToken: String,
    val listenAddress: String = ExternalHttpApiPreferences.DEFAULT_LISTEN_ADDRESS,
    val tlsEnabled: Boolean = false,
    val tlsKeystorePath: String = "",
    val tlsKeystorePassword: String = ""
)

class ExternalHttpApiPreferences private constructor(private val context: Context) {

    val enabledFlow: Flow<Boolean> =
        context.externalHttpApiDataStore.data.map { preferences ->
            preferences[KEY_ENABLED] ?: false
        }

    val portFlow: Flow<Int> =
        context.externalHttpApiDataStore.data.map { preferences ->
            preferences[KEY_PORT] ?: DEFAULT_PORT
        }

    val bearerTokenFlow: Flow<String> =
        context.externalHttpApiDataStore.data.map { preferences ->
            preferences[KEY_BEARER_TOKEN].orEmpty()
        }

    val listenAddressFlow: Flow<String> =
        context.externalHttpApiDataStore.data.map { preferences ->
            preferences[KEY_LISTEN_ADDRESS] ?: DEFAULT_LISTEN_ADDRESS
        }

    val tlsEnabledFlow: Flow<Boolean> =
        context.externalHttpApiDataStore.data.map { preferences ->
            preferences[KEY_TLS_ENABLED] ?: false
        }

    val tlsKeystorePathFlow: Flow<String> =
        context.externalHttpApiDataStore.data.map { preferences ->
            preferences[KEY_TLS_KEYSTORE_PATH].orEmpty()
        }

    val tlsKeystorePasswordFlow: Flow<String> =
        context.externalHttpApiDataStore.data.map { preferences ->
            preferences[KEY_TLS_KEYSTORE_PASSWORD].orEmpty()
        }

    suspend fun setEnabled(enabled: Boolean) {
        context.externalHttpApiDataStore.edit { preferences ->
            preferences[KEY_ENABLED] = enabled
        }
    }

    suspend fun setPort(port: Int) {
        require(isValidPort(port)) { "Invalid port: $port" }
        context.externalHttpApiDataStore.edit { preferences ->
            preferences[KEY_PORT] = port
        }
    }

    suspend fun setListenAddress(address: String) {
        context.externalHttpApiDataStore.edit { preferences ->
            preferences[KEY_LISTEN_ADDRESS] = address.trim().ifBlank { DEFAULT_LISTEN_ADDRESS }
        }
    }

    suspend fun setTlsEnabled(enabled: Boolean) {
        context.externalHttpApiDataStore.edit { preferences ->
            preferences[KEY_TLS_ENABLED] = enabled
        }
    }

    suspend fun setTlsKeystorePath(path: String) {
        context.externalHttpApiDataStore.edit { preferences ->
            preferences[KEY_TLS_KEYSTORE_PATH] = path.trim()
        }
    }

    suspend fun setTlsKeystorePassword(password: String) {
        context.externalHttpApiDataStore.edit { preferences ->
            preferences[KEY_TLS_KEYSTORE_PASSWORD] = password
        }
    }

    suspend fun ensureBearerToken(): String {
        val existing = getConfig().bearerToken
        if (existing.isNotBlank()) {
            return existing
        }
        val generated = generateBearerToken()
        context.externalHttpApiDataStore.edit { preferences ->
            preferences[KEY_BEARER_TOKEN] = generated
        }
        return generated
    }

    suspend fun resetBearerToken(): String {
        val generated = generateBearerToken()
        context.externalHttpApiDataStore.edit { preferences ->
            preferences[KEY_BEARER_TOKEN] = generated
        }
        return generated
    }

    suspend fun getConfig(): ExternalHttpApiConfig {
        val preferences = context.externalHttpApiDataStore.data.first()
        return ExternalHttpApiConfig(
            enabled = preferences[KEY_ENABLED] ?: false,
            port = preferences[KEY_PORT] ?: DEFAULT_PORT,
            bearerToken = preferences[KEY_BEARER_TOKEN].orEmpty(),
            listenAddress = preferences[KEY_LISTEN_ADDRESS] ?: DEFAULT_LISTEN_ADDRESS,
            tlsEnabled = preferences[KEY_TLS_ENABLED] ?: false,
            tlsKeystorePath = preferences[KEY_TLS_KEYSTORE_PATH].orEmpty(),
            tlsKeystorePassword = preferences[KEY_TLS_KEYSTORE_PASSWORD].orEmpty()
        )
    }

    fun getConfigSync(): ExternalHttpApiConfig = runBlocking {
        getConfig()
    }

    fun getEnabled(): Boolean = runBlocking {
        enabledFlow.first()
    }

    fun getPort(): Int = runBlocking {
        portFlow.first()
    }

    fun getBearerToken(): String = runBlocking {
        bearerTokenFlow.first()
    }

    fun getListenAddress(): String = runBlocking {
        listenAddressFlow.first()
    }

    fun getTlsEnabled(): Boolean = runBlocking {
        tlsEnabledFlow.first()
    }

    fun getTlsKeystorePath(): String = runBlocking {
        tlsKeystorePathFlow.first()
    }

    fun getTlsKeystorePassword(): String = runBlocking {
        tlsKeystorePasswordFlow.first()
    }

    companion object {
        const val DEFAULT_PORT = 8094
        const val DEFAULT_LISTEN_ADDRESS = "0.0.0.0"

        fun isValidListenAddress(address: String): Boolean {
            val a = address.trim()
            if (a.isEmpty()) return false
            if (a == "localhost") return true
            return kotlin.runCatching {
                val parsed = java.net.InetAddress.getByName(a)
                !parsed.isAnyLocalAddress || a == "0.0.0.0" || a == "::"
            }.getOrDefault(false)
        }

        private val KEY_ENABLED = booleanPreferencesKey("external_http_api_enabled")
        private val KEY_PORT = intPreferencesKey("external_http_api_port")
        private val KEY_BEARER_TOKEN = stringPreferencesKey("external_http_api_bearer_token")
        private val KEY_LISTEN_ADDRESS = stringPreferencesKey("external_http_api_listen_address")
        private val KEY_TLS_ENABLED = booleanPreferencesKey("external_http_api_tls_enabled")
        private val KEY_TLS_KEYSTORE_PATH = stringPreferencesKey("external_http_api_tls_keystore_path")
        private val KEY_TLS_KEYSTORE_PASSWORD = stringPreferencesKey("external_http_api_tls_keystore_password")

        @Volatile
        private var INSTANCE: ExternalHttpApiPreferences? = null

        fun getInstance(context: Context): ExternalHttpApiPreferences {
            return INSTANCE ?: synchronized(this) {
                val instance = ExternalHttpApiPreferences(context.applicationContext)
                INSTANCE = instance
                instance
            }
        }

        fun isValidPort(port: Int): Boolean {
            return port in 1..65535
        }

        private fun generateBearerToken(): String {
            return UUID.randomUUID().toString().replace("-", "")
        }
    }
}
