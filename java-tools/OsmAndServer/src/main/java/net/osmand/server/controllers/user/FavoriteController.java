package net.osmand.server.controllers.user;

import com.google.gson.Gson;
import net.osmand.data.Amenity;
import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.services.FavoriteService;
import net.osmand.server.api.services.GpxService;
import net.osmand.server.api.services.StorageService.InternalZipFile;
import net.osmand.server.api.services.UserdataService;
import net.osmand.server.controllers.pub.UserSessionResources;
import net.osmand.server.utils.GpxJson;
import net.osmand.server.utils.WebGpxParser;
import net.osmand.server.utils.exception.OsmAndPublicApiException;
import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.GpxUtilities;
import net.osmand.shared.gpx.primitives.WptPt;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.*;

import jakarta.servlet.http.HttpSession;
import java.io.File;
import java.io.IOException;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static net.osmand.shared.gpx.GpxUtilities.HIDDEN_EXTENSION;

@Controller
@RequestMapping("/mapapi/fav")
public class FavoriteController {

    private static final String SHORT_DESCRIPTION_TAG = GpxUtilities.OSM_PREFIX + Amenity.SHORT_DESCRIPTION;

    @Autowired
    UserdataService userdataService;
    
    @Autowired
    WebGpxParser webGpxParser;
    
    @Autowired
    protected GpxService gpxService;
    
    @Autowired
    protected FavoriteService favoriteService;

    @Autowired
    UserSessionResources sessionResources;
    
    Gson gson = GpxJson.create();
    
    @PostMapping(value = "/delete")
    @ResponseBody
    public ResponseEntity<String> deleteFav(@RequestBody String data,
                                            @RequestParam String fileName,
                                            @RequestParam Long updatetime,
                                            @RequestParam int ind,
											HttpSession session) throws IOException {
        CloudUserDevicesRepository.CloudUserDevice dev = favoriteService.getUserId();
        GpxFile file = favoriteService.createGpxFile(fileName, dev, updatetime, session);
        if (file != null) {
            deleteWptPtAtIndex(file, gson.fromJson(data, WebGpxParser.Wpt.class).name, ind);
        } else
            throw new OsmAndPublicApiException(UserdataService.ERROR_CODE_FILE_NOT_AVAILABLE,
                    UserdataService.ERROR_MESSAGE_FILE_IS_NOT_AVAILABLE);
        
        return favoriteService.updateFavoriteFile(fileName, dev, updatetime, file, session);
    }
    
    @PostMapping(value = "/update-all-favorites")
    @ResponseBody
    public ResponseEntity<String> updateAllFavorites(@RequestBody List<String> data,
                                                     @RequestParam String fileName,
                                                     @RequestParam String groupName,
                                                     @RequestParam Long updatetime,
                                                     @RequestParam boolean updateTimestamp,
                                                     HttpSession session) throws IOException {
        CloudUserDevicesRepository.CloudUserDevice dev = favoriteService.getUserId();
        GpxFile file = favoriteService.createGpxFile(fileName, dev, updatetime, session);
        UserdataService.ResponseFileStatus respNewGroup;
        if (file != null) {
            boolean hidden = false;
            for (String d : data) {
                WptPt wptPt = webGpxParser.convertToWptPt(gson.fromJson(d, WebGpxParser.Wpt.class));
                if (!hidden) {
                    hidden = Objects.requireNonNull(wptPt.getExtensions()).get(HIDDEN_EXTENSION) != null
                            && wptPt.getExtensions().get(HIDDEN_EXTENSION).equals("true");
                }
                file.updateWptPt(Objects.requireNonNull(wptPt.getName()), data.indexOf(d), wptPt, updateTimestamp);
            }
            boolean groupHidden = file.getPointsGroups().get(groupName).getHidden();
            if (groupHidden != hidden) {
                file.getPointsGroups().get(groupName).setHidden(hidden);
            }
            file.updatePointsGroup(groupName, file.getPointsGroups().get(groupName));

            File newTmpGpx = gpxService.createTmpFileByGpxFile(file, fileName);
            sessionResources.addGpxTempFilesToSession(session, newTmpGpx);
            Date clienttime = null;
            
            if (!updateTimestamp) {
                CloudUserFilesRepository.UserFile userFile = userdataService.getLastFileVersion(dev.userid, fileName, UserdataService.FILE_TYPE_FAVOURITES);
                if (userFile != null) {
                    clienttime = userFile.clienttime;
                }
            }
            favoriteService.uploadFavoriteFile(newTmpGpx, dev, fileName, updatetime, clienttime);
            respNewGroup = favoriteService.createResponse(dev, fileName, file, newTmpGpx);
        } else
            throw new OsmAndPublicApiException(UserdataService.ERROR_CODE_FILE_NOT_AVAILABLE,
                    UserdataService.ERROR_MESSAGE_FILE_IS_NOT_AVAILABLE);
        
        return ResponseEntity.ok(gson.toJson(Map.of(
                "respNewGroup", respNewGroup,
                "respOldGroup", "")));
    }
    
    @PostMapping(value = "/add")
    @ResponseBody
    public ResponseEntity<String> addFav(@RequestBody String data,
                                         @RequestParam String fileName,
                                         @RequestParam(required = false) Long updatetime,
										 HttpSession session) throws IOException {
        CloudUserDevicesRepository.CloudUserDevice dev = favoriteService.getUserId();
        GpxFile file = favoriteService.createGpxFile(fileName, dev, updatetime, session);
        if (file != null) {
            file.addPoint(webGpxParser.convertToWptPt(gson.fromJson(data, WebGpxParser.Wpt.class)));
        } else
            throw new OsmAndPublicApiException(UserdataService.ERROR_CODE_FILE_NOT_AVAILABLE,
                    UserdataService.ERROR_MESSAGE_FILE_IS_NOT_AVAILABLE);
        if (updatetime == null) {
            CloudUserFilesRepository.UserFile userGroupFile = userdataService.getLastFileVersion(dev.userid, fileName, UserdataService.FILE_TYPE_FAVOURITES);
            updatetime = userGroupFile.updatetime.getTime();
        }
        return favoriteService.updateFavoriteFile(fileName, dev, updatetime, file, session);
    }
    
    @PostMapping(value = "/update")
    @ResponseBody
    public ResponseEntity<String> updateFav(@RequestBody String data,
                                            @RequestParam String wptName,
                                            @RequestParam String oldGroupName,
                                            @RequestParam String newGroupName,
                                            @RequestParam Long oldGroupUpdatetime,
                                            @RequestParam Long newGroupUpdatetime,
                                            @RequestParam int ind,
                                            HttpSession session) throws IOException {
        CloudUserDevicesRepository.CloudUserDevice dev = favoriteService.getUserId();
        WebGpxParser.Wpt wpt = gson.fromJson(data, WebGpxParser.Wpt.class);
        WptPt wptPt = webGpxParser.convertToWptPt(wpt);
        boolean changeGroup = !oldGroupName.equals(newGroupName);
        GpxFile newGpxFile = favoriteService.createGpxFile(newGroupName, dev, newGroupUpdatetime, session);
        if (newGpxFile != null) {
            if (changeGroup) {
                newGpxFile.addPoint(wptPt);
            } else {
                WptPt currentWpt = findWptPt(newGpxFile, wptName, ind);
                if (currentWpt != null) {
                    newGpxFile.updateWptPt(currentWpt, wptPt, true);
                    if (wpt.ext != null) {
                        replaceShortDescriptions(currentWpt, wptPt);
                    }
                } else {
                    newGpxFile.addPoint(wptPt);
                }
            }
        } else
            throw new OsmAndPublicApiException(UserdataService.ERROR_CODE_FILE_NOT_AVAILABLE,
                    UserdataService.ERROR_MESSAGE_FILE_IS_NOT_AVAILABLE);
        
        GpxFile oldGpxFile = null;
        if (changeGroup) {
            oldGpxFile = favoriteService.createGpxFile(oldGroupName, dev, oldGroupUpdatetime, session);
            if (oldGpxFile != null) {
                deleteWptPtAtIndex(oldGpxFile, wptName, ind);
            } else
                throw new OsmAndPublicApiException(UserdataService.ERROR_CODE_FILE_NOT_AVAILABLE,
                        UserdataService.ERROR_MESSAGE_FILE_IS_NOT_AVAILABLE);
        }
        
        File newTmpGpx = gpxService.createTmpFileByGpxFile(newGpxFile, newGroupName);
        sessionResources.addGpxTempFilesToSession(session, newTmpGpx);
        favoriteService.uploadFavoriteFile(newTmpGpx, dev, newGroupName, newGroupUpdatetime);
        
        File oldTmpGpx = null;
        if (changeGroup) {
            oldTmpGpx = gpxService.createTmpFileByGpxFile(oldGpxFile, oldGroupName);
            sessionResources.addGpxTempFilesToSession(session, oldTmpGpx);
            favoriteService.uploadFavoriteFile(oldTmpGpx, dev, oldGroupName, oldGroupUpdatetime);
        }
        
        UserdataService.ResponseFileStatus respNewGroup = favoriteService.createResponse(dev, newGroupName, newGpxFile, newTmpGpx);
        UserdataService.ResponseFileStatus respOldGroup = changeGroup ? favoriteService.createResponse(dev, oldGroupName, oldGpxFile, oldTmpGpx) : null;
        
        return ResponseEntity.ok(gson.toJson(Map.of(
                "respNewGroup", respNewGroup,
                "respOldGroup", respOldGroup != null ? respOldGroup : "")));
    }
    
    @PostMapping(value = "/add-group")
    @ResponseBody
    public ResponseEntity<String> addGroup(@RequestBody String data, @RequestParam String groupName,
                                           HttpSession session) throws IOException {
        CloudUserDevicesRepository.CloudUserDevice dev = favoriteService.getUserId();
        WebGpxParser.TrackData trackData = gson.fromJson(data, WebGpxParser.TrackData.class);
        return favoriteService.addNewGroup(trackData, groupName, dev, session);
    }

    @PostMapping(value = "/update-group")
    @ResponseBody
    public ResponseEntity<String> updateGroup(@RequestBody String data,
                                              @RequestParam String fileName,
                                              @RequestParam String groupName,
                                              @RequestParam Long updatetime,
                                              @RequestParam(required = false) Long clienttime,
                                              HttpSession session) throws IOException {
        CloudUserDevicesRepository.CloudUserDevice dev = favoriteService.getUserId();
        WebGpxParser.TrackData groupData = gson.fromJson(data, WebGpxParser.TrackData.class);
        return favoriteService.updateGroup(fileName, groupData, groupName, dev, updatetime, clienttime, session);
    }
    
    @GetMapping(value = "/rename-fav-group")
    @ResponseBody
    public ResponseEntity<String> renameGroup(@RequestParam String oldName,
                                              @RequestParam String newName,
                                              @RequestParam String fullOldName,
                                              @RequestParam String fullNewName,
                                              @RequestParam Long oldUpdatetime,
                                              HttpSession session) throws IOException {
        CloudUserDevicesRepository.CloudUserDevice dev = favoriteService.getUserId();
        GpxFile gpxFile = favoriteService.createGpxFile(fullOldName, dev, oldUpdatetime, session);
        if (gpxFile != null) {
            Map<String, GpxUtilities.PointsGroup> pointsGroups = gpxFile.getPointsGroups();
            GpxUtilities.PointsGroup pointsGroup = pointsGroups.get(oldName);
            if (pointsGroup == null && pointsGroups.size() == 1) {
                pointsGroup = pointsGroups.values().iterator().next();
            }
            if (pointsGroup == null) {
                return ResponseEntity.badRequest().body(FavoriteService.ERROR_GROUP_NOT_FOUND_MSG);
            }
            String oldGroupName = pointsGroup.getName();
            pointsGroup.setName(newName);
            pointsGroup.getPoints().forEach(p -> p.setCategory(newName));
            gpxFile.updatePointsGroup(oldGroupName, pointsGroup);
            
            File tmpGpx = gpxService.createTmpFileByGpxFile(gpxFile, fullNewName);
            sessionResources.addGpxTempFilesToSession(session, tmpGpx);
            try (InternalZipFile fl = InternalZipFile.buildFromFileAndDelete(tmpGpx)) {
                return favoriteService.renameFavFolder(fullOldName, fullNewName, fl, dev);
            }
        }
        return ResponseEntity.badRequest().body(FavoriteService.ERROR_READING_GPX_MSG);
    }

    private static WptPt findWptPt(GpxFile file, String wptName, int index) {
        List<WptPt> points = file.getPointsList();
        if (index < 0 || index >= points.size() || !Objects.equals(points.get(index).getName(), wptName)) {
            return null;
        }
        return points.get(index);
    }

    private static void replaceShortDescriptions(WptPt point, WptPt newPoint) {
        Map<String, String> extensions = point.getExtensionsToWrite();
        extensions.keySet().removeIf(FavoriteController::isShortDescriptionTag);
        newPoint.getExtensionsToRead().forEach((key, value) -> {
            if (isShortDescriptionTag(key)) {
                extensions.put(key, value);
            }
        });
    }

    private static boolean isShortDescriptionTag(String key) {
        return key.equals(SHORT_DESCRIPTION_TAG) || key.startsWith(SHORT_DESCRIPTION_TAG + ":");
    }

    private static void deleteWptPtAtIndex(GpxFile file, String wptName, int index) {
        if (findWptPt(file, wptName, index) == null) {
            throw new OsmAndPublicApiException(UserdataService.ERROR_CODE_FILE_NOT_AVAILABLE,
                    FavoriteService.ERROR_FILE_WAS_CHANGED_MSG);
        }
        WptPt point = file.getPointsList().remove(index);
        GpxUtilities.PointsGroup group = file.getPointsGroups().get(point.getCategory());
        if (group != null) {
            group.getPoints().removeIf(p -> p == point);
        }
        long time = System.currentTimeMillis();
        file.setModifiedTime(time);
        file.setPointsModifiedTime(time);
    }
}
