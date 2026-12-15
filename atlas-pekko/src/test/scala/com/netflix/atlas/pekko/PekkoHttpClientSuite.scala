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

import com.netflix.atlas.pekko.PekkoHttpClient.ClientConfig
import com.netflix.spectator.api.DefaultRegistry
import com.netflix.spectator.api.Spectator
import com.netflix.spectator.api.Timer
import com.netflix.spectator.api.Utils
import com.netflix.spectator.ipc.IpcStatus
import munit.FunSuite
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.ConnectionContext
import org.apache.pekko.http.scaladsl.HttpsConnectionContext
import org.apache.pekko.http.scaladsl.model.HttpEntity
import org.apache.pekko.http.scaladsl.model.HttpMethods
import org.apache.pekko.http.scaladsl.model.HttpRequest
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.Uri
import org.apache.pekko.http.scaladsl.model.headers.HttpEncoding
import org.apache.pekko.http.scaladsl.model.headers.HttpEncodings
import org.apache.pekko.http.scaladsl.model.headers.`Content-Encoding`
import org.apache.pekko.http.scaladsl.settings.ConnectionPoolSettings
import org.apache.pekko.stream.scaladsl.Flow
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString

import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.stream.Collectors
import javax.net.ssl.SSLContext
import scala.concurrent.Await
import scala.concurrent.Future
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration
import scala.util.Failure
import scala.util.Success
import scala.util.Try

class PekkoHttpClientSuite extends FunSuite {

  import PekkoHttpClientSuite.*
  private implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName)

  override def afterAll(): Unit = {
    system.terminate()
  }

  override def beforeEach(context: BeforeEach): Unit = {
    val globalRegistry = Spectator.globalRegistry()
    globalRegistry.removeAll()
    globalRegistry.add(new DefaultRegistry())
  }

  private def assertClientCall(status: IpcStatus, count: Long): Unit = {
    val timers = Spectator
      .globalRegistry()
      .timers()
      .filter { t =>
        t.id.name == "ipc.client.call" && Utils.getTagValue(t.id, status.key) == status.value
      }
      .collect(Collectors.toList[Timer])
    if (timers.isEmpty)
      fail(s"missing expected counter for status: $status")
    else
      assertEquals(timers.stream().mapToLong(_.count).sum(), count, s"status: $status")
  }

  private def decoded(coding: ContentCoding, body: ByteString, chunk: Int): ByteString = {
    val entity = HttpEntity(coding.compress(body))
    val chunked = HttpEntity(
      entity.contentType,
      Source(entity.data.grouped(chunk).toList)
    )
    val response = HttpResponse(StatusCodes.OK, coding.headers, chunked)
    Await.result(
      PekkoHttpClient.decodeIfNeeded(response).runWith(Sink.fold(ByteString.empty)(_ ++ _)),
      Duration(30, TimeUnit.SECONDS)
    )
  }

  ContentCoding.values.foreach { coding =>
    test(s"decodeIfNeeded: $coding") {
      val body = ByteString("a" * 100000 + "b" * 10)
      assertEquals(decoded(coding, body, 100), body)
    }
  }

  test("decodeIfNeeded: content encoding is case insensitive") {
    val body = ByteString("abc" * 1000)
    List("ZSTD" -> ContentCoding.Zstd, "GZip" -> ContentCoding.Gzip).foreach {
      case (name, coding) =>
        val response = HttpResponse(
          StatusCodes.OK,
          List(`Content-Encoding`(HttpEncoding.custom(name))),
          HttpEntity(coding.compress(body))
        )
        val result = Await.result(
          PekkoHttpClient.decodeIfNeeded(response).runWith(Sink.fold(ByteString.empty)(_ ++ _)),
          Duration(30, TimeUnit.SECONDS)
        )
        assertEquals(result, body, name)
    }
  }

  test("decodeIfNeeded: content encoding of identity is not decoded") {
    val body = ByteString("abc")
    val response = HttpResponse(
      StatusCodes.OK,
      List(`Content-Encoding`(HttpEncodings.identity)),
      HttpEntity(body)
    )
    val result = Await.result(
      PekkoHttpClient.decodeIfNeeded(response).runWith(Sink.fold(ByteString.empty)(_ ++ _)),
      Duration(30, TimeUnit.SECONDS)
    )
    assertEquals(result, body)
  }

  test("unzipIfNeeded: handles zstd") {
    val body = ByteString("abc" * 1000)
    val response = HttpResponse(
      StatusCodes.OK,
      ContentCoding.Zstd.headers,
      HttpEntity(ContentCoding.Zstd.compress(body))
    )
    val result = Await.result(
      PekkoHttpClient.unzipIfNeeded(response).runWith(Sink.fold(ByteString.empty)(_ ++ _)),
      Duration(30, TimeUnit.SECONDS)
    )
    assertEquals(result, body)
  }

  test("singleRequest: ipc metrics on success") {
    val responses = List(
      Success(HttpResponse(StatusCodes.OK))
    )
    val client = new TestHttpClient(system, responses)
    val future = client.singleRequest(HttpRequest(HttpMethods.GET, Uri("/test")))
    Await.ready(future, Duration.Inf)
    future.value match {
      case Some(Success(_)) => assertClientCall(IpcStatus.success, 1)
      case response         => fail(s"invalid respones: $response")
    }
  }

  test("singleRequest: ipc metrics on failure") {
    val responses = List(
      Success(HttpResponse(StatusCodes.Unauthorized))
    )
    val client = new TestHttpClient(system, responses)
    val future = client.singleRequest(HttpRequest(HttpMethods.GET, Uri("/test")))
    Await.ready(future, Duration.Inf)
    future.value match {
      case Some(Success(_)) => assertClientCall(IpcStatus.access_denied, 1)
      case response         => fail(s"invalid respones: $response")
    }
  }

  test("singleRequest: ipc metrics on exception") {
    val responses = List(
      Failure(new NullPointerException())
    )
    val client = new TestHttpClient(system, responses)
    val future = client.singleRequest(HttpRequest(HttpMethods.GET, Uri("/test")))
    Await.ready(future, Duration.Inf)
    future.value match {
      case Some(Failure(_)) => assertClientCall(IpcStatus.unexpected_error, 1)
      case response         => fail(s"invalid respones: $response")
    }
  }

  private def flowRequest(client: PekkoHttpClient, request: HttpRequest): Try[HttpResponse] = {
    val settings = ConnectionPoolSettings(system)
      .withMaxRetries(3)
      .withBaseConnectionBackoff(FiniteDuration(0, TimeUnit.MILLISECONDS))
      .withMaxConnectionBackoff(FiniteDuration(0, TimeUnit.MILLISECONDS))
    flowRequest(client, request, ClientConfig(settings = Some(settings)))
  }

  private def flowRequest(
    client: PekkoHttpClient,
    request: HttpRequest,
    config: ClientConfig
  ): Try[HttpResponse] = {
    val future = Source
      .single(request)
      .map(r => r -> NotUsed)
      .via(client.superPool(config))
      .map(_._1)
      .runWith(Sink.head)
    Await.result(future, Duration.Inf)
  }

  test("superPool: ipc metrics on success") {
    val responses = List(
      Success(HttpResponse(StatusCodes.OK))
    )
    val client = new TestHttpClient(system, responses)
    flowRequest(client, HttpRequest(HttpMethods.GET, Uri("/test"))) match {
      case Success(_) => assertClientCall(IpcStatus.success, 1)
      case response   => fail(s"invalid respones: $response")
    }
  }

  test("superPool: ipc metrics on failure") {
    val responses = List(
      Success(HttpResponse(StatusCodes.Unauthorized))
    )
    val client = new TestHttpClient(system, responses)
    flowRequest(client, HttpRequest(HttpMethods.GET, Uri("/test"))) match {
      case Success(_) => assertClientCall(IpcStatus.access_denied, 1)
      case response   => fail(s"invalid respones: $response")
    }
  }

  test("superPool: ipc metrics on exception") {
    val responses = List(
      Failure(new NullPointerException()),
      Failure(new NullPointerException()),
      Failure(new NullPointerException()),
      Failure(new NullPointerException())
    )
    val client = new TestHttpClient(system, responses)
    flowRequest(client, HttpRequest(HttpMethods.GET, Uri("/test"))) match {
      case Failure(_) => assertClientCall(IpcStatus.unexpected_error, 4)
      case response   => fail(s"invalid respones: $response")
    }
  }

  test("superPool: uses default connection context from create") {
    val ctx = ConnectionContext.httpsClient(SSLContext.getDefault)
    val client = new ContextCapturingClient(system, Some(ctx))
    flowRequest(client, HttpRequest(HttpMethods.GET, Uri("/test")))
    assertEquals(client.lastContext, ctx)
  }

  test("superPool: config connection context overrides default") {
    val defaultCtx = ConnectionContext.httpsClient(SSLContext.getDefault)
    val overrideCtx = ConnectionContext.httpsClient(SSLContext.getDefault)
    val client = new ContextCapturingClient(system, Some(defaultCtx))
    val config = ClientConfig(connectionContext = Some(overrideCtx))
    flowRequest(client, HttpRequest(HttpMethods.GET, Uri("/test")), config)
    assertEquals(client.lastContext, overrideCtx)
  }

  test("superPool: ipc metrics on throttled") {
    val responses = List(
      Success(HttpResponse(StatusCodes.TooManyRequests)),
      Success(HttpResponse(StatusCodes.TooManyRequests)),
      Success(HttpResponse(StatusCodes.TooManyRequests)),
      Success(HttpResponse(StatusCodes.OK))
    )
    val client = new TestHttpClient(system, responses)
    flowRequest(client, HttpRequest(HttpMethods.GET, Uri("/test"))) match {
      case Success(_) =>
        assertClientCall(IpcStatus.throttled, 3)
        assertClientCall(IpcStatus.success, 1)
      case response =>
        fail(s"invalid respones: $response")
    }
  }
}

object PekkoHttpClientSuite {

  /** Records the connection context passed to the super pool so it can be asserted on. */
  class ContextCapturingClient(
    system: ActorSystem,
    defaultContext: Option[HttpsConnectionContext]
  ) extends PekkoHttpClient.HttpClientImpl("test", defaultContext)(system) {

    @volatile var lastContext: HttpsConnectionContext = _

    override protected def superPoolFlow[C](
      connectionContext: HttpsConnectionContext,
      settings: ConnectionPoolSettings
    ): Flow[(HttpRequest, C), (Try[HttpResponse], C), NotUsed] = {
      lastContext = connectionContext
      Flow[(HttpRequest, C)].map {
        case (_, context) => Success(HttpResponse(StatusCodes.OK)) -> context
      }
    }
  }

  class TestHttpClient(system: ActorSystem, responses: List[Try[HttpResponse]])
      extends PekkoHttpClient.HttpClientImpl("test")(system) {

    private val queue = {
      val responseQueue = new ArrayBlockingQueue[Try[HttpResponse]](responses.size)
      responses.foreach(responseQueue.add)
      responseQueue
    }

    override protected def doSingleRequest(request: HttpRequest): Future[HttpResponse] = {
      val response = queue.poll()
      if (response == null)
        Future.failed(new IllegalStateException("no valid response"))
      else
        Future.fromTry(response)
    }

    override protected def superPoolFlow[C](
      connectionContext: HttpsConnectionContext,
      settings: ConnectionPoolSettings
    ): Flow[(HttpRequest, C), (Try[HttpResponse], C), NotUsed] = {
      Flow[(HttpRequest, C)]
        .map {
          case (_, context) =>
            val response = queue.poll()
            if (response == null)
              throw new IllegalStateException("no valid response")
            else
              response -> context
        }
    }
  }
}
