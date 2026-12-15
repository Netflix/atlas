/*
 * Copyright 2014-2026 Netflix, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.netflix.atlas.pekko

import java.lang.reflect.Type
import java.util.zip.Deflater
import com.netflix.iep.service.ClassFactory
import com.netflix.spectator.api.Registry
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import com.typesafe.scalalogging.StrictLogging
import org.apache.pekko.http.scaladsl.coding.Coders
import org.apache.pekko.http.scaladsl.model.EntityStreamSizeException
import org.apache.pekko.http.scaladsl.model.HttpHeader
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.http.scaladsl.model.IllegalRequestException
import org.apache.pekko.http.scaladsl.model.StatusCode
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.headers.RawHeader
import org.apache.pekko.http.scaladsl.server.AuthenticationFailedRejection
import org.apache.pekko.http.scaladsl.server.AuthorizationFailedRejection
import org.apache.pekko.http.scaladsl.server.CircuitBreakerOpenRejection
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.MalformedRequestContentRejection
import org.apache.pekko.http.scaladsl.server.MethodRejection
import org.apache.pekko.http.scaladsl.server.Rejection
import org.apache.pekko.http.scaladsl.server.RejectionHandler
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.pattern.CircuitBreakerOpenException
import tools.jackson.core.JacksonException

import java.time.DateTimeException

class RequestHandler(config: Config, registry: Registry, classFactory: ClassFactory)
    extends StrictLogging {

  def routes: Route = {
    val endpoints = loadRoutesFromConfig()
    if (endpoints.isEmpty) RequestHandler.notFound
    else {
      // Routes defined by the included WebApi classes from the `atlas.pekko.api-endpoints`
      // config setting
      val routes = endpoints.tail.foldLeft(endpoints.head.routes) {
        case (acc, r) => acc ~ r.routes
      }
      RequestHandler.standardOptions(routes, RequestHandler.Settings(config))
    }
  }

  private def endpoints: List[String] = {
    import scala.jdk.CollectionConverters.*
    config.getStringList("atlas.pekko.api-endpoints").asScala.toList.distinct
  }

  /**
    * In many cases the final list will come from several config files with values getting appended
    * to the list. To avoid unnecessary duplication the class list will be deduped so that only
    * the first instance of a class will be used. The order in the list is otherwise maintained.
    */
  private def loadRoutesFromConfig(): List[WebApi] = {
    try {
      import scala.compat.java8.FunctionConverters.*
      val routeClasses = endpoints
      val bindings = Map[Type, AnyRef](
        classOf[Config]   -> config,
        classOf[Registry] -> registry
      ).withDefaultValue(null)
      routeClasses.map { cls =>
        logger.info(s"loading webapi class: $cls")
        classFactory.newInstance[WebApi](cls, bindings.asJava)
      }
    } catch {
      case e: Exception =>
        logger.error("failed to instantiate api endpoints", e)
        throw e
    }
  }
}

object RequestHandler extends StrictLogging {

  import CustomDirectives.*

  private val defaultSettings = Settings(ConfigFactory.load())

  case class Settings(config: Config) {

    val corsHostPatterns: List[String] = {
      import scala.jdk.CollectionConverters.*
      config.getStringList("atlas.pekko.cors-host-patterns").asScala.toList.distinct
    }

    val diagnosticHeaders: List[HttpHeader] = {
      import scala.jdk.CollectionConverters.*
      config
        .getConfigList("atlas.pekko.diagnostic-headers")
        .asScala
        .map { c =>
          RawHeader(c.getString("name"), c.getString("value"))
        }
        .toList
        .distinct
    }

    // Lazy for the same reason as `requestAuthenticator` below: it resolves a classpath resource
    // using the thread context class loader, so it must not be built eagerly for the
    // `defaultSettings` singleton where both the config source and the current thread may not be
    // the ones used when the routes are actually wired.
    lazy val serviceDoc: ServiceDoc = ServiceDoc(config)

    val corsEnabled: Boolean = {
      config.getBoolean("atlas.pekko.request-handler.cors")
    }

    val handleCompression: Boolean = {
      config.getBoolean("atlas.pekko.request-handler.compression")
    }

    val enableAccessLog: Boolean = {
      config.getBoolean("atlas.pekko.request-handler.access-log")
    }

    val closeProbability: Double = {
      config.getDouble("atlas.pekko.request-handler.close-probability")
    }

    // Lazy so the authenticator is built only when the routes are actually wired (the real
    // `Settings(config)` path), not eagerly for the `defaultSettings` singleton built from
    // `ConfigFactory.load()` at object init. A stateful authenticator otherwise gets constructed
    // early from the wrong config source (and twice).
    lazy val requestAuthenticator: RequestAuthenticator = {
      RequestAuthenticator(config)
    }
  }

  // Decoders for requests, same as the default set used with the `decodeRequest` directive with
  // support for zstd added.
  private val RequestDecoders = Seq(
    Coders.NoCoding,
    Coders.Gzip,
    Coders.Deflate,
    ZstdDecoder
  )

  // Custom set of encoders, same as the default set used with the `encodeResponse` directive
  // except that the compression level is set to best speed rather than the default to reduce
  // the computation overhead
  private val CompressedResponseEncoders = Seq(
    Coders.Gzip(compressionLevel = Deflater.BEST_SPEED),
    Coders.Deflate(compressionLevel = Deflater.BEST_SPEED)
  )

  /**
    * Wraps a route with the standard options that we typically use for error handling,
    * logging, CORS support, compression, etc.
    *
    * @param route
    *     The user route to wrap with the standard options.
    * @param settings
    *     Configuration options to adjust the behavior of the handler. See the reference.conf
    *     for more information.
    */
  def standardOptions(route: Route, settings: Settings = defaultSettings): Route = {

    // Default paths to always include
    val ok = path("ok") {
      // Default endpoint for testing that always returns 200
      extractClientIP { ip =>
        val msg = ip.toIP.map(_.toString()).getOrElse("unknown")
        complete(HttpResponse(StatusCodes.OK, entity = msg))
      }
    }

    // Establish the caller identity for the user routes. The health-check `ok` route is left
    // outside the authenticator so that a strict authenticator cannot fail load-balancer probes.
    // Placing the authenticator here, inside the exception/rejection handling, the access log, and
    // the CORS wrapper below, ensures its rejections are rendered by the standard error handling,
    // included in the access log, and carry CORS headers.
    // Serve the agent facing service doc here rather than from an endpoint class so that the
    // location advertised by the link header below is always mapped, whatever set of endpoints
    // is configured. It is inside the authenticator so access to it is treated the same as any
    // other route, and after the user routes so that it cannot shadow a configured endpoint.
    val finalRoutes = ok ~ settings.requestAuthenticator(route ~ settings.serviceDoc.routes)

    // Automatically deal with compression
    val gzip =
      if (!settings.handleCompression) finalRoutes
      else
        encodeResponseWith(Coders.NoCoding, CompressedResponseEncoders*) {
          decodeRequestWith(RequestDecoders*) { finalRoutes }
        }

    // Add a default exception handler
    val error = handleExceptions(exceptionHandler) {
      handleRejections(rejectionHandler) { gzip }
    }

    // Add close directive to help balance connections
    val close = closeConnection(settings.closeProbability) {
      error
    }

    // Include all requests in the access log
    val log =
      if (!settings.enableAccessLog) close
      else
        accessLog(settings.diagnosticHeaders) { close }

    // Point clients at the agent facing service doc. Applied outside the access log so this
    // fixed header is not recorded on every log entry, and as a default header so a route that
    // sets its own `Link` header takes precedence.
    val serviceDoc = settings.serviceDoc.linkHeader match {
      case Some(h) => respondWithDefaultHeader(h) { log }
      case None    => log
    }

    // Add CORS headers to all responses
    if (settings.corsEnabled)
      cors(settings.corsHostPatterns) { serviceDoc }
    else
      serviceDoc
  }

  def errorResponse(t: Throwable): HttpResponse = {
    // Log exception to make it easier to access the full stack trace. This could be
    // high volume if there are a lot of failed requests, so it could have a performance
    // impact if enabled. The exception is logged here rather than in `exceptionHandler`
    // so that any exceptions coming from `handleRejections` will also get logged.
    logger.trace("request failed with exception", t)

    // Determine most appropriate status code to use based on the exception type
    t match {
      case e @ (_: IllegalArgumentException | _: IllegalStateException | _: JacksonException |
          _: DateTimeException) =>
        DiagnosticMessage.error(StatusCodes.BadRequest, e)
      case e: NoSuchElementException =>
        DiagnosticMessage.error(StatusCodes.NotFound, e)
      case e: IllegalRequestException =>
        // Problem with the request such as a body that is not in the encoding the
        // `Content-Encoding` header claims, use the status chosen by Pekko, typically 400.
        DiagnosticMessage.error(e.status, e)
      case e: EntityStreamSizeException =>
        DiagnosticMessage.error(StatusCodes.ContentTooLarge, e)
      case e: CircuitBreakerOpenException =>
        DiagnosticMessage.error(StatusCodes.ServiceUnavailable, e)
      case e: Throwable =>
        DiagnosticMessage.error(StatusCodes.InternalServerError, e)
    }
  }

  private def exceptionHandler: PartialFunction[Throwable, Route] = {
    case t => complete(errorResponse(t))
  }

  private def rejectionHandler: RejectionHandler = {
    val builder = RejectionHandler
      .newBuilder()
      .handle {
        case CircuitBreakerOpenRejection(t) =>
          complete(errorResponse(t))
        case MalformedRequestContentRejection(_, t) =>
          complete(errorResponse(t))
        case MethodRejection(m) =>
          error(StatusCodes.MethodNotAllowed, s"method not allowed: ${m.name()}")
        case AuthenticationFailedRejection(_, _) =>
          error(StatusCodes.Unauthorized, "not authenticated")
        case AuthorizationFailedRejection =>
          error(StatusCodes.Forbidden, "not authorized")
        case CustomRejection(status, message) =>
          error(status, message)
        case r: Rejection =>
          error(StatusCodes.BadRequest, r.toString)
      }
      .handleNotFound(notFound)
    builder.result()
  }

  private def error(status: StatusCode, msg: String): Route = {
    complete(DiagnosticMessage.error(status, msg))
  }

  private def notFound: Route = { ctx =>
    val msg = s"path not found: ${ctx.request.uri.path.toString()}"
    ctx.complete(DiagnosticMessage.error(StatusCodes.NotFound, msg))
  }
}
