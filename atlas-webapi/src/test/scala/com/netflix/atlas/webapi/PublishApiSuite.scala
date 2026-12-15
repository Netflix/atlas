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
package com.netflix.atlas.webapi

import org.apache.pekko.actor.Actor
import org.apache.pekko.actor.Props
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.headers.RawHeader
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.http.scaladsl.testkit.RouteTestTimeout
import com.netflix.atlas.core.model.DatapointTuple
import com.netflix.atlas.pekko.CallerContext
import com.netflix.atlas.pekko.CustomDirectives
import com.netflix.atlas.pekko.CustomRejection
import com.netflix.atlas.pekko.Principal
import com.netflix.atlas.pekko.RequestAuthenticator
import com.netflix.atlas.pekko.RequestHandler
import com.netflix.atlas.pekko.testkit.MUnitRouteSuite
import com.netflix.atlas.webapi.PublishApi.FailureMessage
import com.netflix.atlas.webapi.PublishApi.PublishRequest
import com.typesafe.config.ConfigFactory

class PublishApiSuite extends MUnitRouteSuite {

  import PublishApiSuite.*

  import scala.concurrent.duration.*

  private implicit val routeTestTimeout: RouteTestTimeout = RouteTestTimeout(5.second)

  system.actorOf(Props(new TestActor), "publish")

  private val routes = RequestHandler.standardOptions((new PublishApi).routes)

  test("publish no content") {
    Post("/api/v1/publish") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("publish empty object") {
    Post("/api/v1/publish", "{}") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
      assertEquals(lastUpdate, Nil)
    }
  }

  test("publish simple batch") {
    val json = s"""{
        "tags": {
          "cluster": "foo",
          "node": "i-123"
        },
        "metrics": [
          {
            "tags": {"name": "cpuUser"},
            "timestamp": ${System.currentTimeMillis()},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(lastUpdate, PublishPayloads.decodeBatch(json))
    }
  }

  test("publish too old") {
    val json = s"""{
        "metrics": [
          {
            "tags": {"name": "cpuUser"},
            "timestamp": ${System.currentTimeMillis() / 1000},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("partial failure") {
    val json = s"""{
        "metrics": [
          {
            "tags": {"name": "cpuUser"},
            "timestamp": ${System.currentTimeMillis() / 1000},
            "value": 42.0
          },
          {
            "tags": {"name": "cpuSystem"},
            "timestamp": ${System.currentTimeMillis()},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.Accepted)
      assertEquals(lastUpdate, PublishPayloads.decodeBatch(json).tail)
    }
  }

  test("publish bad json") {
    Post("/api/v1/publish", "fubar") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("publish invalid object") {
    Post("/api/v1/publish", "{\"foo\":\"bar\"}") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("publish batch with common tags and no metrics") {
    Post("/api/v1/publish", """{"tags": {"app": "test"}}""") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
      assertEquals(lastUpdate, Nil)
    }
  }

  test("publish datapoint without tags") {
    val json = s"""{
        "metrics": [
          {
            "timestamp": ${System.currentTimeMillis()},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("publish datapoint without tags but with common tags") {
    val json = s"""{
        "tags": {"name": "cpuUser"},
        "metrics": [
          {
            "timestamp": ${System.currentTimeMillis()},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
    }
  }

  test("publish metric is not an object") {
    val dp = s"""{"tags": {"name": "a"}, "timestamp": ${
        System.currentTimeMillis()
      }, "value": 1.0}"""
    Post("/api/v1/publish", s"""{"metrics": [42, $dp]}""") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("publish metrics is not an array") {
    Post("/api/v1/publish", """{"metrics": {"a": 1}}""") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("publish tag value is null") {
    val json = s"""{
        "metrics": [
          {
            "tags": {"name": "cpuUser", "bad": null},
            "timestamp": ${System.currentTimeMillis() / 1000},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("publish tag value is empty") {
    val json = s"""{
        "metrics": [
          {
            "tags": {"name": "cpuUser", "bad": ""},
            "timestamp": ${System.currentTimeMillis() / 1000},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("publish validation failure") {
    val json = s"""{
        "metrics": [
          {
            "tags": {"no-name": "cpuUser"},
            "timestamp": ${System.currentTimeMillis() / 1000},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("publish partial validation failure") {
    val json = s"""{
        "metrics": [
          {
            "tags": {"no-name": "cpuUser"},
            "timestamp": ${System.currentTimeMillis()},
            "value": 42.0
          },
          {
            "tags": {"name": "cpuUser"},
            "timestamp": ${System.currentTimeMillis()},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.Accepted)
    }
  }

  test("publish-fast alias") {
    val json = s"""{
        "tags": {
          "cluster": "foo",
          "node": "i-123"
        },
        "metrics": [
          {
            "tags": {"name": "cpuUser"},
            "timestamp": ${System.currentTimeMillis()},
            "value": 42.0
          }
        ]
      }"""
    Post("/api/v1/publish-fast", json) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(lastUpdate, PublishPayloads.decodeBatch(json))
    }
  }

  // A strict authenticator is how to require an identified caller for the publish endpoints, no
  // setting on the API is needed. See `StrictAppAuthenticator`.
  private val strictRoutes = {
    val config = ConfigFactory
      .parseString(
        s"""atlas.pekko.request-handler.authenticator = "${
            classOf[StrictAppAuthenticator].getName
          }""""
      )
      .withFallback(ConfigFactory.load())
    RequestHandler.standardOptions((new PublishApi).routes, RequestHandler.Settings(config))
  }

  private val batch = s"""{
      "metrics": [
        {
          "tags": {"name": "cpuUser"},
          "timestamp": ${System.currentTimeMillis()},
          "value": 42.0
        }
      ]
    }"""

  test("strict authenticator rejects publish without a caller") {
    lastUpdate = Nil
    Post("/api/v1/publish", batch) ~> strictRoutes ~> check {
      assertEquals(response.status, StatusCodes.Unauthorized)
      assertEquals(lastUpdate, Nil)
    }
  }

  test("strict authenticator rejects publish-fast without a caller") {
    lastUpdate = Nil
    Post("/api/v1/publish-fast", batch) ~> strictRoutes ~> check {
      assertEquals(response.status, StatusCodes.Unauthorized)
      assertEquals(lastUpdate, Nil)
    }
  }

  test("strict authenticator accepts publish with a caller") {
    lastUpdate = Nil
    Post("/api/v1/publish", batch).addHeader(
      RawHeader(AppHeader, "test-app")
    ) ~> strictRoutes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      assertEquals(lastUpdate, PublishPayloads.decodeBatch(batch))
    }
  }

  test("strict authenticator leaves the health check open") {
    Get("/ok") ~> strictRoutes ~> check {
      assertEquals(response.status, StatusCodes.OK)
    }
  }
}

object PublishApiSuite {

  @volatile var lastUpdate: List[DatapointTuple] = Nil

  /** Header used by the test authenticator to identify the calling app. */
  val AppHeader = "X-Test-App"

  /**
    * Example of a strict authenticator. It establishes the caller from a header and rejects the
    * request with a 401 if the header is missing, so no route behind it can be reached by an
    * anonymous caller. The header is trivially spoofable by any client, so it is only suitable
    * for a test. A real implementation would use the transport or an upstream proxy.
    */
  class StrictAppAuthenticator extends RequestAuthenticator {

    override def apply(route: Route): Route = {
      optionalHeaderValueByName(AppHeader) {
        case Some(app) =>
          val principal = Principal(Principal.Kind.App, app)
          CustomDirectives.recordCaller(CallerContext(principal, principal, None)) {
            route
          }
        case None =>
          reject(CustomRejection(StatusCodes.Unauthorized, "caller identity is required"))
      }
    }
  }

  class TestActor extends Actor {

    def receive: Receive = {
      case req @ PublishRequest(Nil, Nil, _, _) =>
        lastUpdate = Nil
        req.complete(HttpResponse(StatusCodes.BadRequest))
      case req @ PublishRequest(Nil, failures, _, _) =>
        lastUpdate = Nil
        val msg = FailureMessage.error(failures)
        req.complete(HttpResponse(StatusCodes.BadRequest, entity = msg.toJson))
      case req @ PublishRequest(values, Nil, _, _) =>
        lastUpdate = values
        req.complete(HttpResponse(StatusCodes.OK))
      case req @ PublishRequest(values, failures, _, _) =>
        lastUpdate = values
        val msg = FailureMessage.partial(failures)
        req.complete(HttpResponse(StatusCodes.Accepted, entity = msg.toJson))
    }
  }
}
