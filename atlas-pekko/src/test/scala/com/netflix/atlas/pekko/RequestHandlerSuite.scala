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

import org.apache.pekko.actor.ActorSystem

import com.github.luben.zstd.Zstd
import java.io.ByteArrayOutputStream
import java.util.zip.GZIPOutputStream
import org.apache.pekko.http.scaladsl.model.HttpEntity
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.headers.*
import org.apache.pekko.http.scaladsl.testkit.RouteTestTimeout
import com.netflix.atlas.json3.Json
import com.netflix.atlas.pekko.testkit.MUnitRouteSuite
import com.netflix.iep.service.DefaultClassFactory
import com.netflix.spectator.api.NoopRegistry
import com.typesafe.config.ConfigFactory

import java.lang.reflect.Type

class RequestHandlerSuite extends MUnitRouteSuite {

  import scala.concurrent.duration.*

  private implicit val routeTestTimeout: RouteTestTimeout = RouteTestTimeout(5.second)

  private val config = ConfigFactory.parseString(
    """
      |atlas.pekko.api-endpoints = [
      |  "com.netflix.atlas.pekko.TestApi"
      |]
      |atlas.pekko.cors-host-patterns = [".suffix.com", "www.exact-match.com", "localhost"]
      |atlas.pekko.diagnostic-headers = [
      |  {
      |    name = "test"
      |    value = "12345"
      |  }
      |]
      |atlas.pekko.request-handler {
      |  cors = true
      |  compression = true
      |  access-log = true
      |  close-probability = 0.0
      |}
      |atlas.pekko.service-doc {
      |  resource = "www/llms.txt"
      |  title = "Test service guide"
      |}
    """.stripMargin
  )

  private val bindings: java.util.function.Function[Type, AnyRef] = {
    case c: Class[?] if c.isAssignableFrom(classOf[ActorSystem]) =>
      system
    case _ =>
      null.asInstanceOf[AnyRef]
  }

  private val handler =
    new RequestHandler(config, new NoopRegistry, new DefaultClassFactory(bindings))
  private val routes = handler.routes

  test("/not-found") {
    Get("/not-found") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.NotFound)
    }
  }

  test("/ok") {
    Get("/ok") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
    }
  }

  test("service doc link header") {
    Get("/not-found") ~> routes ~> check {
      val link = response.headers.find(_.is("link")).map(_.value)
      assertEquals(
        link,
        Some("</.well-known/llms.txt>; rel=service-doc; title=\"Test service guide\"")
      )
    }
  }

  test("service doc served at advertised location") {
    Get("/.well-known/llms.txt") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assert(responseAs[String].contains("Agent facing document"))
    }
  }

  test("cors preflight") {
    Options("/api/v2/ip") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
    }
  }

  private def checkCorsHeaders(origin: String): Unit = {
    val header = Origin(HttpOrigin(origin))
    Options("/api/v2/ip").addHeader(header) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assert(response.headers.size >= 5)
      response.headers.foreach {
        case `Access-Control-Allow-Origin`(v) =>
          assertEquals(origin, v.toString)
        case `Access-Control-Allow-Methods`(vs) =>
          assertEquals("GET,PATCH,POST,PUT,DELETE", vs.map(_.name()).mkString(","))
        case `Access-Control-Max-Age`(age) =>
          assertEquals(age, 600L)
        case `Access-Control-Allow-Credentials`(v) =>
          assert(v)
        case h if h.is("vary") =>
          assertEquals(h.value, "Origin")
        case h if h.is("test") =>
          assertEquals(h.value, "12345")
        case h =>
          fail(s"unexpected header: $h")
      }
    }
  }

  test("cors preflight has cors headers") {
    checkCorsHeaders("http://localhost")
  }

  test("cors headers with suffix match") {
    checkCorsHeaders("http://www.suffix.com")
    checkCorsHeaders("http://abc.def.foo.bar.suffix.com")
  }

  test("cors headers with exact match") {
    checkCorsHeaders("http://www.exact-match.com")
  }

  test("cors headers with exact match and https") {
    checkCorsHeaders("https://www.exact-match.com")
  }

  test("cors headers with exact match and explicit port") {
    checkCorsHeaders("http://www.exact-match.com:12345")
  }

  private def checkNoCorsHeaders(origin: String): Unit = {
    // Origin header validates the URI is valid, for this test case we use the RawHeader
    // to bypass those checks
    val header = RawHeader("Origin", origin)
    Get("/ok").addHeader(header) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      // The service doc link is present on every response, including this one
      val headers = response.headers.filterNot(_.is("link"))
      assertEquals(headers, List(RawHeader("test", "12345")))
    }
  }

  test("cors headers should not be applied if host does not match") {
    checkNoCorsHeaders("https://www.unknown.com")
  }

  test("cors headers should not be applied if origin uri is invalid") {
    checkNoCorsHeaders("https://www.bad-uri.||.suffix.com")
  }

  test("cors check works for local file") {
    checkNoCorsHeaders("null")
  }

  private def gzip(data: Array[Byte]): Array[Byte] = {
    val baos = new ByteArrayOutputStream
    val out = new GZIPOutputStream(baos)
    out.write(data)
    out.close()
    baos.toByteArray
  }

  private def gzip(s: String): Array[Byte] = gzip(s.getBytes("UTF-8"))

  private def zstd(s: String): Array[Byte] = Zstd.compress(s.getBytes("UTF-8"))

  private val zstdHeader = `Content-Encoding`(ZstdDecoder.encoding)

  private val gzipHeader = `Content-Encoding`(HttpEncodings.gzip)

  test("/jsonparse") {
    Post("/jsonparse", "\"foo\"") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(responseAs[String], "foo")
    }
  }

  test("/jsonparse with smile content") {
    val content = HttpEntity(
      CustomMediaTypes.`application/x-jackson-smile`.toContentType,
      Json.smileEncode("foo")
    )
    Post("/jsonparse", content) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(responseAs[String], "foo")
    }
  }

  test("/jsonparse with smile but wrong content-type") {
    val content = HttpEntity(Json.smileEncode("foo"))
    Post("/jsonparse", content) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("/jsonparse with gzipped request") {
    val content = HttpEntity(gzip("\"foo\""))
    Post("/jsonparse", content).addHeader(gzipHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(responseAs[String], "foo")
    }
  }

  test("/jsonparse with smile content and gzipped") {
    val content = HttpEntity(
      CustomMediaTypes.`application/x-jackson-smile`.toContentType,
      gzip(Json.smileEncode("foo"))
    )
    Post("/jsonparse", content).addHeader(gzipHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(responseAs[String], "foo")
    }
  }

  test("/jsonparse with gzip header but body not compressed") {
    val content = HttpEntity("\"foo\"")
    Post("/jsonparse", content).addHeader(gzipHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("/jsonparse with gzip header but truncated body") {
    val data = gzip("\"foo\"")
    val content = HttpEntity(data.take(data.length - 6))
    Post("/jsonparse", content).addHeader(gzipHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("/jsonparse with zstd request") {
    val content = HttpEntity(zstd("\"foo\""))
    Post("/jsonparse", content).addHeader(zstdHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(responseAs[String], "foo")
    }
  }

  test("/jsonparse with smile content and zstd") {
    val content = HttpEntity(
      CustomMediaTypes.`application/x-jackson-smile`.toContentType,
      Zstd.compress(Json.smileEncode("foo"))
    )
    Post("/jsonparse", content).addHeader(zstdHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(responseAs[String], "foo")
    }
  }

  test("/jsonparse with zstd request larger than a chunk") {
    val value = "a" * (1024 * 1024)
    val content = HttpEntity(zstd(s"\"$value\""))
    Post("/jsonparse", content).addHeader(zstdHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(responseAs[String], value)
    }
  }

  test("/jsonparse with zstd request with multiple frames") {
    val content = HttpEntity(zstd("\"fo") ++ zstd("o\""))
    Post("/jsonparse", content).addHeader(zstdHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(responseAs[String], "foo")
    }
  }

  test("/jsonparse with zstd header but body not compressed") {
    val content = HttpEntity("\"foo\"")
    Post("/jsonparse", content).addHeader(zstdHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("/jsonparse with zstd header but truncated body") {
    val data = zstd("\"foo\"")
    val content = HttpEntity(data.take(data.length - 2))
    Post("/jsonparse", content).addHeader(zstdHeader) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("/chunked with wrong method") {
    Post("/chunked") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.MethodNotAllowed)
    }
  }

  test("/circuit-breaker") {
    // Trigger failure to open the breaker
    Get("/circuit-breaker") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.InternalServerError)
    }

    // Ensure rejection handler returns 503
    Get("/circuit-breaker") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.ServiceUnavailable)
    }
  }

  test("authorization rejection is 403") {
    Post("/unauthorized") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.Forbidden)
    }
  }

  test("authentication rejection is 401") {
    Post("/unauthenticated") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.Unauthorized)
    }
  }
}
