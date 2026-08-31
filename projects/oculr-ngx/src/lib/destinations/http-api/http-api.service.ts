/*
 * @license
 * Copyright (c) 2025 Progressive Casualty Insurance Company. All Rights Reserved.
 *
 * Use of this source code is governed by an MIT license that can be found at
 * https://opensource.progressive.com/resources/license
*/

import { HttpClient, HttpErrorResponse, HttpRequest, HttpResponse } from '@angular/common/http';
import { Injectable, NgZone } from '@angular/core';
import { asapScheduler, EMPTY, Observable, throwError, timer } from 'rxjs';
import { catchError, filter, ignoreElements, map, mergeMap, retryWhen, switchMap, tap } from 'rxjs/operators';
import { AppConfiguration } from '../../models/app-configuration.interface';
import { DestinationConfig } from '../../models/destination-config.interface';
import { Destinations } from '../../models/destinations.enum';
import { AnalyticsEventBusService } from '../../services/analytics-event-bus.service';
import { ConfigurationService } from '../../services/configuration.service';

@Injectable()
export class HttpApiService {
  private static readonly maxPayloadBytes = 100_000;
  private config: DestinationConfig | undefined;

  constructor(
    private configuration: ConfigurationService,
    private eventBus: AnalyticsEventBusService,
    private zone: NgZone,
    private http: HttpClient
  ) {}

  init(): void {
    this.configuration.appConfig$
      .pipe(
        filter((config: AppConfiguration) => !!config),
        map((config: AppConfiguration) => config.destinations?.find((dest) => dest.name === Destinations.HttpApi)),
        filter((config?: DestinationConfig) => this.loadAndValidateConfig(config)),
        switchMap(() => {
          const eventPipe = this.config?.sendCustomEvents ? this.eventBus.customEvents$ : this.eventBus.events$;
          return eventPipe.pipe(
            filter((event: unknown) => !!event),
            tap((event: unknown) => this.zone.runOutsideAngular(() => this.log(event))),
            ignoreElements()
          );
        })
      )
      .subscribe();
  }

  log(event: unknown): void {
    const { method, endpoint, headers } = this.config as DestinationConfig;

    if (method && endpoint) {
      let body: unknown;
      let payloadSize: number;
      try {
        body = this.sanitizeEvent(event);
        payloadSize = new TextEncoder().encode(JSON.stringify(body) ?? '').length;
      } catch {
        console.warn('Unable to serialize event for this destination, dropping event');
        return;
      }
      if (payloadSize > HttpApiService.maxPayloadBytes) {
        console.warn('Event exceeds the maximum payload size for this destination, dropping event');
        return;
      }

      this.http
        .request(method, endpoint, { headers, body })
        .pipe(
          retryWhen(this.retryStrategy()),
          catchError((err: HttpErrorResponse) => {
            console.warn('Unable to reach destination', {
              status: err.status,
              statusText: err.statusText,
              message: `Failed to ${method} to ${endpoint} : ${err.message}`,
            });
            return EMPTY;
          })
        )
        .subscribe();
    }
  }

  private sanitizeEvent(event: unknown): unknown {
    return this.sanitizeValue(event, new WeakSet<object>());
  }

  private sanitizeValue(value: unknown, seen: WeakSet<object>): unknown {
    if (value instanceof HttpRequest) {
      return { method: value.method, url: value.urlWithParams };
    }
    if (value instanceof HttpResponse || value instanceof HttpErrorResponse) {
      return { status: value.status, statusText: value.statusText, url: value.url };
    }
    if (!value || typeof value !== 'object') {
      return value;
    }
    if (seen.has(value)) {
      return undefined;
    }
    seen.add(value);
    if (Array.isArray(value)) {
      return value.map((item) => this.sanitizeValue(item, seen));
    }
    const prototype = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null) {
      return value;
    }
    const sanitized: Record<string, unknown> = {};
    for (const [key, val] of Object.entries(value)) {
      sanitized[key] = this.sanitizeValue(val, seen);
    }
    return sanitized;
  }

  private retryStrategy =
    (maxRetryAttempts = 3, scalingDuration = 1000, includedStatusCodes = [0]) =>
    (attempts: Observable<HttpErrorResponse>) => {
      return attempts.pipe(
        mergeMap((error: HttpErrorResponse, i: number) => {
          const retryAttempt = i + 1;
          if (
            retryAttempt > maxRetryAttempts ||
            includedStatusCodes.filter((code: number) => code === error.status).length === 0
          ) {
            return throwError(error);
          }
          return timer(retryAttempt * scalingDuration, asapScheduler);
        })
      );
    };

  private loadAndValidateConfig(config?: DestinationConfig): boolean {
    if (config) {
      if (!config.endpoint) {
        console.warn('An endpoint is required to send events to this destination');
        return false;
      }
      if (!config.method) {
        console.warn('An HTTP method is required to send events to this destination');
        return false;
      }
      if (!config.endpoint.toLowerCase().startsWith('https://')) {
        console.warn('An https:// endpoint is required to send events to this destination');
        return false;
      }
      this.config = config;
      return true;
    }
    return false;
  }
}
