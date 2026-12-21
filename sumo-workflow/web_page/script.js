on("ready", function(){
    var PORT = "8010";

    /**
     * @class
     * @param display: the display string
     * @param internal: the internal string, like the VClass string in SUMO
     * @param fringeFactor: initial fringe factor value
     * @param count: initial count value
     */
    function Settings(){
        this.init.apply(this, arguments);
    }

    Settings.prototype = {
        init: function(display, internal, fringeFactor, count, enabled){
            this.internal = internal;

            var node = elem("<div>", {className: "container"});
            var header = elem("<h4>", {textContent: display});
            header.append("<img>", {src: "images/" + internal + ".png"});
            node.append(header);
            this.enable = elem("<input>", {type: "checkbox", checked: enabled});
            node.append(this.enable);

            var options = elem("<div>", {className: "options"});
            var label = elem("<label>", {textContent: "Through Traffic Factor"});
            this.fringeFactor = elem("<input>", {type: "number", min: .5, max: 100, step: .1, value: fringeFactor});
            label.append(this.fringeFactor);
            options.append(label);

            label = elem("<label>", {textContent: "Count", title: "Count per hour per kilometer"});
            this.count = elem("<input>", {type: "number", min: .2, max: 100, step: .1, value: count});
            label.append(this.count);
            options.append(label);

            node.append(options);
            elem("#vehicle-controls").append(node);
        },

        toJSON: function(){
            if(this.enable.checked){
                return {
                    fringeFactor: parseFloat(this.fringeFactor.value),
                    count: parseFloat(this.count.value)
                };
            }
            return null;
        }
    };

    var vehicleClasses = [
        new Settings("Cars", "passenger", 5, 12, true),
        new Settings("Trucks", "truck", 5, 8),
        new Settings("Bus", "bus", 5, 4),
        new Settings("Motorcycles", "motorcycle", 2, 4),
        new Settings("Bicycles", "bicycle", 2, 6),
        new Settings("Pedestrians", "pedestrian", 1, 10),
        new Settings("Trams", "tram", 20, 2),
        new Settings("Urban trains", "rail_urban", 40, 2),
        new Settings("Trains", "rail", 40, 2),
        new Settings("Ships", "ship", 40, 2)
    ];

    function RoadTypes(){
        this.init.apply(this, arguments);
    }

    RoadTypes.prototype = {
        init: function (category, typeList) {
            this.category = category;
            this.typeList = typeList;

            var node = elem("<div>", {className: "container"});
            var header = elem("<h4>", {textContent: category});
            var checkbox = elem("<input>",{type: "checkbox", checked:true, className: "checkAll", id: category.toLowerCase()});
            node.append(header);
            node.append(checkbox);

            var types = elem("<div>", {className: "roadTypes " + category.toLowerCase()});
            var label = elem("<label>");

            for (var i = 0; i < typeList.length; i++) {
                label = elem("<label>", {textContent: typeList[i]});
                let roadTypeId = this.category + "_" + typeList[i]
                this.roadTypeCheck = elem("<input>",{type: "checkbox", checked:true, id: roadTypeId});

                label.append(this.roadTypeCheck);
                types.append(label);
            }

            node.append(types);
            elem("#road-types").append(node);
        },

        getEnabledTypeList: function () {
            var retEnabledTypeList = [];
            for (var j = 0; j < this.typeList.length; j++) {
                var roadTypeId = this.category + "_" + this.typeList[j];
                if (document.getElementById(roadTypeId).checked) {
                    retEnabledTypeList.push(this.typeList[j]);
                    if (this.typeList[j].match(/^(motorway|trunk|primary|secondary|tertiary)$/)) {
                        retEnabledTypeList.push(this.typeList[j] + "_link");
                    }
                }
            }
            return retEnabledTypeList;
        }
    };

    const categories = {};
    categories["Highway"] = ["motorway", "trunk", "primary","secondary", "tertiary", "unclassified", "residential",
        "living_street", "unsurfaced", "service", "raceway", "bus_guideway"];
    categories["Pedestrians"] = ["track", "footway", "pedestrian", "path", "bridleway", "cycleway", "step", "steps",
        "stairs"];              //"Pedestrians" has also the "highway" key in OSM, this will be transformed in startBuild()
    categories["Railway"] = ["preserved", "tram", "subway", "light_rail", "rail", "highspeed", "monorail"];
    categories["Aeroway"] = ["stopway", "parking_position", "taxiway", "taxilane", "runway", "highway_strip"]
    categories["Waterway"] = ["river", "canal"];
    categories["Aerialway"] = ["cable_car", "gondola"];
    categories["Route"] = ["ferry"];

    var roadClasses = [];

    for (const [key, value] of Object.entries(categories)) {
        roadClasses.push(new RoadTypes(key, value));
    }

    var activeTab = null;

    /**
     * @function
     * @param id: the id of the tab to open
     */
    function openTab(id){
        var tab = elems(".tab")[id];
        var side = elem("#side");
        var control = elems(".controls")[id];

        // clicked on the open tab, close everything
        if(activeTab === id){
            side.classList.remove("open");
            control.classList.remove("open");
            tab.classList.remove("open");
            activeTab = null;
        } else {
            // open the side and control
            side.classList.add("open");
            control.classList.add("open");
            tab.classList.add("open");

            // close the other tab, if there is one
            if(activeTab !== null){
                elems(".controls")[activeTab].classList.remove("open");
                elems(".tab")[activeTab].classList.remove("open");
            }

            activeTab = id;
        }
    }

    elems(".tab").forEach(function(tab, index){
        tab.dataset.symbol = tab.textContent;
        tab.on("click", function(){
            openTab(index);
        });
    });

    openTab(0);

    var canvas = elem("canvas");
    var canvasActive = false;
    var canvasRect = [.1, .1, .75, .9];
    var ctx = canvas.getContext("2d");

    /**
     * @function
     * sets the canvas to full page size
     */
    function setCanvasSize(){
        canvas.width = innerWidth;
        canvas.height = innerHeight;
        draw();
    }

    setCanvasSize();
    on("resize", setCanvasSize);

    /**
     * @function
     * draws the rect on the canvas, to select an area
     **/
    function draw(){
        var x0 = canvas.width * canvasRect[0],
            y0 = canvas.height * canvasRect[1],
            x1 = canvas.width * canvasRect[2],
            y1 = canvas.height * canvasRect[3];

        ctx.clearRect(0, 0, canvas.width, canvas.height);

        ctx.fillStyle = "#808080";
        ctx.globalAlpha = .5;

        ctx.fillRect(0, 0, canvas.width, canvas.height);
        ctx.clearRect(x0, y0, x1 - x0, y1 - y0);
        updateAreaInfo();
    }

    var mouse = {
        x: 0, // last x coordinate
        y: 0, // last y coordinates
        area: null // if mouse button is down, and in which function; move or resize
    }

    canvas.on("mousedown", function(evt){
        mouse.area = changeMousePointer(evt.clientX, evt.clientY, true);
    });
    canvas.on("mouseup", function(evt){
        mouse.area = null;
        changeMousePointer(evt.clientX, evt.clientY);
    });

    function changeMousePointer(x, y, down){
        var x0 = canvas.width * canvasRect[0],
            y0 = canvas.height * canvasRect[1],
            x1 = canvas.width * canvasRect[2],
            y1 = canvas.height * canvasRect[3];

        var cursor = "", t = 20; //tolerance

        if(lequal(x0 - t, x, x1 + t) && lequal(y0 - t, y, y1 + t)){
            if(lequal(y0 - t, y, y0 + t))
                cursor += "n";
            else if(lequal(y1 - t, y, y1 + t))
                cursor += "s";

            if(lequal(x0 - t, x, x0 + t))
                cursor += "w";
            else if(lequal(x1 - t, x, x1 + t))
                cursor += "e";

            if(cursor) cursor += "-resize";
            else if(mouse.area || down) cursor = "move";
            else cursor = "pointer";
        } else
            cursor = "auto"

        canvas.style.cursor = cursor;
        return cursor.match(/^([nsm])?([we])?/);
    }

    canvas.on("mousemove", function(evt){
        changeMousePointer(evt.clientX, evt.clientY);
        var dx = (evt.clientX - mouse.x) / canvas.width, dy = (evt.clientY - mouse.y) / canvas.height;
        mouse.x = evt.clientX;
        mouse.y = evt.clientY;
        if(mouse.area !== null){
            if(mouse.area[1] == "n"){
                if((canvasRect[1] + dy)<=canvasRect[3]){
                    canvasRect[1] += dy;
                } else if ((canvasRect[1] + dy)>canvasRect[3]){
                    [canvasRect[1], canvasRect[3]] = [canvasRect[3], canvasRect[1]];
                    canvasRect[3] += dy;
                    mouse.area[1] = "s";
                }
            }
            else if(mouse.area[1] == "s"){
                if((canvasRect[3] + dy)>=canvasRect[1]){
                    canvasRect[3] += dy;
                } else if ((canvasRect[3] + dy)<canvasRect[1]){
                    [canvasRect[1], canvasRect[3]] = [canvasRect[3], canvasRect[1]];
                    canvasRect[1] += dy;
                    mouse.area[1] = "n";
                }
            }

            if(mouse.area[2] == "w"){
                if((canvasRect[0] + dx)<=canvasRect[2]){
                    canvasRect[0] += dx;
                } else if ((canvasRect[0] + dx)>canvasRect[2]){
                    [canvasRect[0], canvasRect[2]] = [canvasRect[2], canvasRect[0]];
                    canvasRect[2] += dx;
                    mouse.area[2] = "e";
                }
            }
            else if(mouse.area[2] == "e"){
                if((canvasRect[2] + dx)>=canvasRect[0]){
                    canvasRect[2] += dx;
                } else if ((canvasRect[2] + dx)<canvasRect[0]){
                    [canvasRect[0], canvasRect[2]] = [canvasRect[2], canvasRect[0]];
                    canvasRect[0] += dx;
                    mouse.area[2] = "w";
                }
            }

            if(mouse.area[1] == "m"){
                canvasRect[0] += dx;
                canvasRect[1] += dy;
                canvasRect[2] += dx;
                canvasRect[3] += dy;
            }

            draw();
        }
    });

    /**
     * @function
     * checks if the checkbox is checked and displays the canvas in this case, else not
     **/
    function toggleCanvas(){
        if(canvasToggle.checked){
            canvasActive = true;
            canvas.style.removeProperty("display");
        } else {
            canvasActive = false;
            canvas.style.display = "none";
        }
        updateAreaInfo();
    }

    var canvasToggle = elem("#canvas-toggle");

    canvasToggle.on("click", toggleCanvas);
    toggleCanvas();

    // function to check or uncheck all checkboxes for a certain roadType
    var checkOrUncheckAll = function() {
        Array.from(document.querySelectorAll(".roadTypes." + this.getAttribute("id") + " input[type=checkbox]")).forEach(el => el.checked = this.checked);
    };

    // listen if a roadType checkbox is selected/unselected
    var roadTypeCheckboxes = document.getElementsByClassName("checkAll"); 

    Array.from(roadTypeCheckboxes).forEach(function(element) {
        element.addEventListener("click", checkOrUncheckAll);
    });

    // OSM map
    // avoid cross domain resource sharing issues (#3991)
    // (https://gis.stackexchange.com/questions/83953/openlayers-maps-issue-with-ssl)
    var map = new OpenLayers.Map("map");
    var maplayer = new OpenLayers.Layer.OSM("OpenStreetMap", 
    // Official OSM tileset as protocol-independent URLs
    [
        'https://a.tile.openstreetmap.org/${z}/${x}/${y}.png',
        'https://b.tile.openstreetmap.org/${z}/${x}/${y}.png',
        'https://c.tile.openstreetmap.org/${z}/${x}/${y}.png'
    ], null);
    map.addLayer(maplayer);

    function setPosition(lon, lat){
        if(!lon || !lat){
            latLon = elem("#lat_lon").value.split(" ")
            lon = parseFloat(latLon[1]);
            lat = parseFloat(latLon[0]);
        } else {
            elem("#lat_lon").value = lat.toFixed(6) + " " + lon.toFixed(6);
        }

        var leftHandBounds = [new OpenLayers.Bounds(-9, 50, 3, 60), // British Isles
                              new OpenLayers.Bounds(66, 3, 90, 30), // India, Pakistan
                              new OpenLayers.Bounds(95, -45, 179, 2), // Australia, Indonesia
                              new OpenLayers.Bounds(-20, -35, 40, -15), // Southern Africa
                              new OpenLayers.Bounds(135, 30, 150, 42), // Japan
                             ];
        elem("#leftHand").checked = false;
        for (var i = 0; i < leftHandBounds.length; i++) {
            if (leftHandBounds[i].contains(lon, lat)) {
                elem("#leftHand").checked = true;
                break;
            }
        }
        console.log("Using ", lon, lat, " coordinates")
        var lonLat = new OpenLayers.LonLat(lon, lat);
        lonLat.transform(
            new OpenLayers.Projection("EPSG:4326"), // transform from WGS 1984
            map.getProjectionObject() // to Spherical Mercator Projection
        );

        map.setCenter(lonLat, 16);
    }

    function setPositionByString() {
        query = elem("#address").value
        $.ajax({
        url: "https://nominatim.openstreetmap.org/search?q=" + query + "&format=json&polygon=0&addressdetails=0&limit=1&callback",
        cache: false,
        dataType: "json",
            success: function(data) {
                var result = data[0];
                lon = parseFloat(result.lon);
                lat = parseFloat(result.lat);
                setPosition(lon, lat);
            },
            error: function (request, status, err) {
                window.alert('Could not locate address: ' + err);
            }
        });
    }

    elem("#address").on("keyup", function(e){
        if (e.keyCode == 13) {
            setPositionByString();
        }
    });

    var getJSON = function(url, callback) {
        var xhr = new XMLHttpRequest();
        xhr.open('GET', url, true);
        xhr.responseType = 'json';
        xhr.onload = function() {
          var status = xhr.status;
          if (status == 200) {
            callback(null, xhr.response);
          } else {
            callback(status);
          }
        };
        xhr.send();
    };
    

    // set default position to center Bologna
    setPosition(11.343126, 44.493651);

    // set Address field to Bologna
    elem("#address").value = "Bologna"

    /**
     * @listener
     * set the coordinates of the map to current coordinates (got from browser)
     */
    elem("#buttonCurrent").on("click", function(){
        if(!navigator.geolocation) return;

        navigator.geolocation.getCurrentPosition(function(position){
            setPosition(position.coords.longitude, position.coords.latitude);
        });
    });

    /**
     * @listener
     * whenever the input boxes changes, update the map coordinates
     */
    elem("#buttonSearch").on("click", setPositionByString);
    elem("#buttonLatLon").on("click", setPosition);

    /**
     * @listener
     * whenever the map coordinates changes, update the input boxes
     */
    map.events.register("move", map, function(){
        var cor = map.getExtent();
        cor.transform(
            map.getProjectionObject(), // from Spherical Mercator Projection
            new OpenLayers.Projection("EPSG:4326")
        );
        lat = (cor.top + (cor.bottom - cor.top) / 2);
        lon = (cor.left + (cor.right - cor.left) / 2);

        elem("#lat_lon").value = lat.toFixed(6) + " " + lon.toFixed(6);
    });

    var socket;
    var totalSteps;
    var currentStep;
    var presentedErrorLog = false;

    /**
     * @function
     * connects to the socket, when it fails it tries it again after five seconds
     */
    function connectSocket(){
        var address = location.hostname;
        // when accessing via file, location.hostname is an empty string, so guess that the server is on localhost
        if(!address)
            address = "localhost";
        try {
            console.log("Connecting to ws://" + address + ":" + PORT)
            socket = new WebSocket("ws://" + address + ":" + PORT);
        } catch(e){
            // connection failed, wait five seconds, then try again
	    setTimeout(connectSocket, 5000);
            return;
        }

        socket.onerror = function(error) {
            if (presentedErrorLog == false) {
            window.alert("Socket connection failed. Please open the OSM WebWizard by using osmWebWizard.py or the link in your start menu.");
            presentedErrorLog = true;
            }
        };
	
        // whenever the socket closes (e.g. restart) try to reconnect
        socket.addEventListener("close", connectSocket);
        socket.addEventListener("message", function(evt){
            var message = evt.data;
            // get the first space
            var index = message.indexOf(" ");
            // split the message type from the message
            var type = message.substr(0, index);
            message = message.substr(index + 1);

            if(type === "zip"){
                showZip(message);
            } else if(type === "report"){
                currentStep++;
                elem("#status > span").textContent = message;
                elem("#status > div").style.width = (100 * currentStep / totalSteps) + "%";

                if(currentStep === totalSteps){
                    setTimeout(function(){
                        elem("#status").style.display = "none";
                    elem("#export-button").style.display = "block";
                    }, 2000);
                }
            } else if(type === "steps"){
                totalSteps = parseInt(message);
                currentStep = 0;
            }
        });
    }

    // connectSocket();

    /**
     * @function
     * generate and send the data to the websocket
     */
    function startBuild(){
        var cor = map.getExtent();
        cor.transform(
            map.getProjectionObject(), // from Spherical Mercator Projection
            new OpenLayers.Projection("EPSG:4326")
        );

        var data = {
            poly: elem("#polygons").checked,
            duration: parseInt(elem("#duration").value),
            publicTransport: elem("#publicTransport").checked,
            leftHand: elem("#leftHand").checked,
            decal: elem("#decal").checked,
            carOnlyNetwork: elem("#carOnlyNetwork").checked,
            elevation: elem("#elevation").checked,
            use_cache: elem("#use-cache").checked,
            mono: elem("#mono").checked,
            area_per_partition_km2: parseFloat(elem("#area_pp").value)||1.0,
            use_dua_iterate: elem("#use-dua-iterate").checked,
            dua_iterations: parseInt((elem("#dua-iterations") && elem("#dua-iterations").value) ? elem("#dua-iterations").value : 30), // numero di iterazioni di default
            vehicles: {},
            roadTypes:{},                                                            // sab-inf
            output: {},
            osm: "",
            osmMirror: "https://overpass-api.de/api/interpreter",
            output_folder: "/opt/airflow/simulation_folder/",
            prefix: "osm",
            tiles: 1,
            gzip: false
        };

        // calculates the coordinates of the rectangle if area-picking is active
        if(canvasActive){
            var width = cor.right - cor.left;
            var height = cor.bottom - cor.top;
            data.coords = [
                cor.left + width * canvasRect[0],
                cor.top + height * canvasRect[3],
                cor.left + width * canvasRect[2],
                cor.top + height * canvasRect[1]
            ];
        } else
            data.coords = [cor.left, cor.bottom, cor.right, cor.top];

        vehicleClasses.forEach(function(vehicleClass){
            var result = vehicleClass.toJSON();
            if(result)
                data.vehicles[vehicleClass.internal] = result;
        });

        roadClasses.forEach(function(roadType){
            var result = roadType.getEnabledTypeList();
            if(result){
                // in OSM "pedestrians" have also the key "highway", therefore we prepare the data accordingly
                if(roadType.category == "Pedestrians" || roadType.category == "Highway"){
                    try{
                        data.roadTypes["Highway"] = data.roadTypes["Highway"].concat(result);
                    }catch (e){
                        if (e instanceof TypeError) {
                            data.roadTypes["Highway"] = result;
                        }
                    }
                }else
                    data.roadTypes[roadType.category] = result;
            }
        });

        // Get checked output types
        var results_panel = elems("#general-results_1 input")
        results_panel.forEach((result) =>{
                data.output[result.id] = result.checked
        })

        var results_panel = elems("#general-results_2 input")
        results_panel.forEach((result) =>{
                data.output[result.id] = result.checked
        })

        console.log("Sending data...", data)

        // try {
        //     socket.send(JSON.stringify(data));
        // } catch(e){
        //     return;
        // }

        // Trigger the Airflow SUMO Workflow
        triggerWorkflow(data)
        

        elem("#status").style.display = "block";
        elem("#export-button").style.display = "none";
    }

    elem("#export-button").on("click", startBuild);

    /**
     * @function
     * @param uri: a base64-encoded string for a zip file
     * shows a download dialog to save the zip file
     */
    function showZip(uri){
        var url = "data:application/zip;base64," + uri;

        // using a temporarily link to trigger the download dialog
        var link = elem("<a>", {
            download: "osm.zip",
            href: url,
            target: "_blank"
        });

        document.body.appendChild(link);
        link.click();
        document.body.removeChild(link);
    }

    // Trigger Workflow functions
    function triggerWorkflow(data){
        console.log("Triggering SUMO workflow...");
        var body = {
            conf : data
        };
        var airflow_host = location.hostname ? location.hostname : "fdelduca-master.mmwunibo.it";
        
        fetch("http://" + airflow_host + ":8080/api/v1/dags/sumo_workflow/dagRuns", {
            method: "POST",
            headers: {
                "Authorization": "Basic " + btoa("airflow:airflow"),
                "Content-Type": "application/json"
            },
            body: JSON.stringify(body)
        })
        .then(response => {
            if (!response.ok) throw new Error("Trigger failed");
            return response.json();
        })
        .then(response_obj => {
            console.log(response_obj);
            setTimeout(checkRunStatus, 2000, response_obj["dag_run_id"]);
        })
        .catch(error => console.error("Error triggering workflow:", error));
    }
/*
    function checkRunStatus(dag_run_id){
        console.log("Checking run status...")
        httpRequest = new XMLHttpRequest();

        httpRequest.onreadystatechange = function() {
            if(httpRequest.readyState == 4 && httpRequest.status == 200) {
                console.log(response_obj["state"])
                response_obj = JSON.parse(httpRequest.responseText)
                
                if(response_obj["state"] === "success" || response_obj["state"] === "failed"){
                    elem("#status").style.display = "FINITO";
                    elem("#export-button").style.display = "block";
                }else{
                    setTimeout(checkRunStatus, 2000, response_obj["dag_run_id"])
                }

                if(response_obj["state"] === "success"){
                    elem("#status").style.display = "SUCCESSO";
                    elem("#status > span").textContent = "Simulazione completata con successo!";
                    // 2. Crea un nuovo pulsante in memoria
                    var btnRisultati = elem("<button>", {textContent: "Apri VNC e Visualizza"});
                    
                    // 3. Assegna l'evento di click al nuovo pulsante
                    btnRisultati.on("click", function() {
                        // Usa il BOM per aprire una nuova scheda in modo sicuro
                        window.open("http://" + airflow_host + ":6080/vnc.html", "_blank");
                    });
                    
                    // 4. Inserisci fisicamente il pulsante nella pagina HTML, dentro il div "#status"
                    elem("#status").append(btnRisultati);

                }


            }
        }
        var airflow_host = location.hostname ? location.hostname : "fdelduca-master.mmwunibo.it";
        httpRequest.open("GET", "http://" + airflow_host + ":8080/api/v1/dags/sumo_workflow/dagRuns/" + dag_run_id);
        httpRequest.setRequestHeader("Authorization", "Basic " + btoa("airflow:airflow"));
        httpRequest.send();
    }*/

    function checkRunStatus(dag_run_id){
        console.log("Checking run status...");
        var airflow_host = location.hostname ? location.hostname : "fdelduca-master.mmwunibo.it";
        
        fetch("http://" + airflow_host + ":8080/api/v1/dags/sumo_workflow/dagRuns/" + dag_run_id, {
            headers: {
                "Authorization": "Basic " + btoa("airflow:airflow")
            }
        })
        .then(response => response.json())
        .then(response_obj => {
            console.log("Stato Airflow:", response_obj["state"]);
            
            if(response_obj["state"] === "success" || response_obj["state"] === "failed"){
                elem("#status").style.display = "none";
                elem("#export-button").style.display = "block";
            } else {
                setTimeout(checkRunStatus, 2000, dag_run_id);
            }
            
            if(response_obj["state"] === "success"){
                var vuoiVisualizzare = confirm("Simulazione completata con successo!\\nVuoi aprire la Control Room per visualizzare i risultati?");
                if (vuoiVisualizzare) {
                    getFolderAndRedirect(dag_run_id);
                }
            }
        })
        .catch(error => console.error("Error checking status:", error));
    }
    // Nuova funzione per estrarre la cartella da XCom e reindirizzare
    function getFolderAndRedirect(dag_run_id) {
        console.log("Recupero cartella da XCom per run:", dag_run_id);
        var airflow_host = location.hostname ? location.hostname : "fdelduca-master.mmwunibo.it";
        var xcomUrl = `http://${airflow_host}:8080/api/v1/dags/sumo_workflow/dagRuns/${dag_run_id}/taskInstances/download_osm_network/xcomEntries/return_value`;
        
        fetch(xcomUrl, {
            headers: {
                "Authorization": "Basic " + btoa("airflow:airflow")
            }
        })
        .then(response => {
            if (!response.ok) throw new Error("Fetch failed");
            return response.json();
        })
        .then(xcom_data => {
            console.log("Risposta XCom:", xcom_data);
            var match = xcom_data.value.match(/\/simulation_folder\/([0-9\-]+)/);
            if (match && match[1]) {
                var folderName = match[1];
                console.log("Cartella estratta con successo:", folderName);
                window.open("results.html?folder=" + folderName, "_blank");
            } else {
                alert("Impossibile trovare il percorso della simulazione nella risposta di Airflow.");
            }
        })
        .catch(error => {
            alert("Impossibile recuperare i dettagli della cartella da Airflow.");
            if (document.getElementById("btn-dashboard")) {
                document.getElementById("btn-dashboard").disabled = false;
            }
        });
    }

    // =========================================================================
    // CALCOLO AREA GEOGRAFICA E PARTIZIONI IN TEMPO REALE
    // =========================================================================
    function calculateGeodesicAreaKm2(west, south, east, north) {
        var R = 6371000; // Raggio medio Terra in metri (WGS84)
        var dLon = Math.abs(east - west) * (Math.PI / 180.0);
        var sinNorth = Math.sin(north * (Math.PI / 180.0));
        var sinSouth = Math.sin(south * (Math.PI / 180.0));
        var areaM2 = Math.abs(R * R * (sinNorth - sinSouth) * dLon);
        return areaM2 / 1000000.0;
    }

    function updateAreaInfo() {
        if (typeof map === "undefined" || !map || !elem("#area-km2")) return;
        
        var extent = map.getExtent();
        if (!extent) return;

        var cor = extent.clone();
        cor.transform(
            map.getProjectionObject(),
            new OpenLayers.Projection("EPSG:4326")
        );

        var west, south, east, north;

        if (canvasActive) {
            var width = cor.right - cor.left;
            var height = cor.bottom - cor.top;
            west = cor.left + width * canvasRect[0];
            south = cor.top + height * canvasRect[3];
            east = cor.left + width * canvasRect[2];
            north = cor.top + height * canvasRect[1];
        } else {
            west = cor.left;
            south = cor.bottom;
            east = cor.right;
            north = cor.top;
        }

        var areaKm2 = calculateGeodesicAreaKm2(west, south, east, north);

        var areaDisplay = elem("#area-km2");
        var partsDisplay = elem("#area-parts");
        var warnDisplay = elem("#area-warning");
        var westDisplay = elem("#west");
        var eastDisplay = elem("#east");
        var northDisplay = elem("#north");
        var southDisplay = elem("#south");
        var area_per_partition_km2=parseFloat(elem("#area_pp").value);
        var numPartitions = Math.max(1, Math.ceil(areaKm2/area_per_partition_km2));

        if (areaDisplay) {
            areaDisplay.textContent = areaKm2.toFixed(2) + " km²";
        }
        if (westDisplay) westDisplay.textContent = west.toFixed(4) + "°";
        if (southDisplay) southDisplay.textContent = south.toFixed(4) + "°";
        if (eastDisplay) eastDisplay.textContent = east.toFixed(4) + "°";
        if (northDisplay) northDisplay.textContent = north.toFixed(4) + "°";
        if (partsDisplay) {
            partsDisplay.textContent = numPartitions;
            if (numPartitions <= 8) {
                partsDisplay.style.color = "#16a34a"; // Verde (ottimale)
            } else if (numPartitions <= 16) {
                partsDisplay.style.color = "#d97706"; // Arancione (carico medio)
            } else {
                partsDisplay.style.color = "#dc2626"; // Rosso (molto estesa)
            }
        }
        if (warnDisplay) {
            if (numPartitions > 16) {
                warnDisplay.style.display = "block";
            } else {
                warnDisplay.style.display = "none";
            }
        }
    }

    // Registra listener su spostamento e zoom mappa OpenLayers
    if (typeof map !== "undefined" && map && map.events) {
        map.events.register("moveend", map, function() {
            updateAreaInfo();
        });
        map.events.register("zoomend", map, function() {
            updateAreaInfo();
        });
    }

    // Inizializza subito al caricamento
    setTimeout(updateAreaInfo, 1000);

});
